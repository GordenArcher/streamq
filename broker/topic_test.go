// Tests for Topic fan-out and subscriber management.
// Uses nil metrics and a MemoryLog store, no disk I/O in tests.

package broker

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/GordenArcher/streamq/store"
)

func newTestTopic(retention int) *Topic {
	return NewTopic("test-topic", store.NewMemoryLog(retention), nil)
}

func drain(ch <-chan Message, timeout time.Duration) []Message {
	var msgs []Message
	deadline := time.After(timeout)
	for {
		select {
		case msg, open := <-ch:
			if !open {
				return msgs
			}
			msgs = append(msgs, msg)
		case <-deadline:
			return msgs
		}
	}
}

func TestSubscribe_ReturnsSubscriberWithChannel(t *testing.T) {
	topic := newTestTopic(10)
	sub, err := topic.Subscribe("sub-1", "", "sse", -1)
	if err != nil {
		t.Fatalf("Subscribe: unexpected error: %v", err)
	}
	if sub == nil {
		t.Fatal("Subscribe: returned nil subscriber")
	}
	if sub.Ch == nil {
		t.Fatal("Subscribe: subscriber channel is nil")
	}
}

func TestSubscribe_ReplaysFillsChannelBeforeNewMessages(t *testing.T) {
	topic := newTestTopic(20)
	for i := 0; i < 3; i++ {
		topic.Publish(Message{Payload: []byte(fmt.Sprintf("pre-%d", i))})
	}
	sub, err := topic.Subscribe("sub-1", "", "sse", 0)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	msgs := drain(sub.Ch, 100*time.Millisecond)
	if len(msgs) != 3 {
		t.Errorf("replay: got %d messages, want 3", len(msgs))
	}
	for i, msg := range msgs {
		if msg.Offset != int64(i) {
			t.Errorf("replay msg[%d].Offset = %d, want %d", i, msg.Offset, i)
		}
	}
}

func TestSubscribe_TailStartReceivesNoHistory(t *testing.T) {
	topic := newTestTopic(20)
	topic.Publish(Message{Payload: []byte("old")})
	topic.Publish(Message{Payload: []byte("older")})
	sub, err := topic.Subscribe("sub-1", "", "sse", -1)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	msgs := drain(sub.Ch, 50*time.Millisecond)
	if len(msgs) != 0 {
		t.Errorf("tail start: got %d messages, want 0", len(msgs))
	}
}

func TestUnsubscribe_ClosesChannel(t *testing.T) {
	topic := newTestTopic(10)
	sub, _ := topic.Subscribe("sub-1", "", "sse", -1)
	topic.Unsubscribe("sub-1")
	select {
	case _, open := <-sub.Ch:
		if open {
			t.Error("channel still open after Unsubscribe")
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("channel not closed after Unsubscribe (timeout)")
	}
}

func TestUnsubscribe_IdempotentOnUnknownID(t *testing.T) {
	topic := newTestTopic(10)
	topic.Unsubscribe("nonexistent-id")
	topic.Unsubscribe("nonexistent-id")
}

func TestPublish_BroadcastsToAllUngroupedSubscribers(t *testing.T) {
	topic := newTestTopic(10)
	sub1, _ := topic.Subscribe("s1", "", "sse", -1)
	sub2, _ := topic.Subscribe("s2", "", "sse", -1)
	sub3, _ := topic.Subscribe("s3", "", "sse", -1)
	topic.Publish(Message{Payload: []byte("hello")})
	for i, sub := range []*Subscriber{sub1, sub2, sub3} {
		msgs := drain(sub.Ch, 100*time.Millisecond)
		if len(msgs) != 1 {
			t.Errorf("sub%d: got %d messages, want 1", i+1, len(msgs))
		}
	}
}

func TestPublish_DeliveredToExactlyOneConsumerInGroup(t *testing.T) {
	topic := newTestTopic(10)
	const group = "workers"
	sub1, _ := topic.Subscribe("s1", group, "ws", -1)
	sub2, _ := topic.Subscribe("s2", group, "ws", -1)
	sub3, _ := topic.Subscribe("s3", group, "ws", -1)
	for i := 0; i < 3; i++ {
		topic.Publish(Message{Payload: []byte(fmt.Sprintf("job-%d", i))})
	}
	time.Sleep(20 * time.Millisecond)
	s1msgs := drain(sub1.Ch, 50*time.Millisecond)
	s2msgs := drain(sub2.Ch, 50*time.Millisecond)
	s3msgs := drain(sub3.Ch, 50*time.Millisecond)
	total := len(s1msgs) + len(s2msgs) + len(s3msgs)
	if total != 3 {
		t.Errorf("group total = %d, want 3", total)
	}
	if len(s1msgs) == 3 || len(s2msgs) == 3 || len(s3msgs) == 3 {
		t.Error("all messages went to one subscriber — round-robin not working")
	}
}

func TestPublish_GroupAndUngroupedCoexist(t *testing.T) {
	topic := newTestTopic(10)
	broadcast, _ := topic.Subscribe("broadcast", "", "sse", -1)
	worker1, _ := topic.Subscribe("w1", "workers", "ws", -1)
	worker2, _ := topic.Subscribe("w2", "workers", "ws", -1)
	topic.Publish(Message{Payload: []byte("event")})
	time.Sleep(20 * time.Millisecond)
	bMsgs := drain(broadcast.Ch, 50*time.Millisecond)
	if len(bMsgs) != 1 {
		t.Errorf("broadcast: got %d, want 1", len(bMsgs))
	}
	workerTotal := len(drain(worker1.Ch, 50*time.Millisecond)) + len(drain(worker2.Ch, 50*time.Millisecond))
	if workerTotal != 1 {
		t.Errorf("workers total = %d, want 1", workerTotal)
	}
}

func TestPublish_AssignsIncreasingOffsets(t *testing.T) {
	topic := newTestTopic(10)
	sub, _ := topic.Subscribe("s", "", "sse", 0)
	const count = 5
	for i := 0; i < count; i++ {
		topic.Publish(Message{Payload: []byte(fmt.Sprintf("m%d", i))})
	}
	msgs := drain(sub.Ch, 200*time.Millisecond)
	if len(msgs) != count {
		t.Fatalf("got %d messages, want %d", len(msgs), count)
	}
	for i := 1; i < len(msgs); i++ {
		if msgs[i].Offset <= msgs[i-1].Offset {
			t.Errorf("offsets not increasing at index %d", i)
		}
	}
}

func TestPublish_ConcurrentPublishAndSubscribe(t *testing.T) {
	topic := newTestTopic(500)
	var wg sync.WaitGroup
	const (
		publishers   = 5
		messagesEach = 20
		subscribers  = 10
	)
	wg.Add(publishers)
	for p := 0; p < publishers; p++ {
		p := p
		go func() {
			defer wg.Done()
			for m := 0; m < messagesEach; m++ {
				topic.Publish(Message{Payload: []byte(fmt.Sprintf("p%d-m%d", p, m))})
			}
		}()
	}
	wg.Add(subscribers)
	for s := 0; s < subscribers; s++ {
		s := s
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("sub-%d", s)
			sub, err := topic.Subscribe(id, "", "sse", -1)
			if err != nil {
				t.Errorf("Subscribe %s: %v", id, err)
				return
			}
			drain(sub.Ch, 20*time.Millisecond)
			topic.Unsubscribe(id)
		}()
	}
	wg.Wait()
}

func TestStats_ReturnsAccurateCount(t *testing.T) {
	topic := newTestTopic(10)
	topic.Subscribe("s1", "", "sse", -1)
	topic.Subscribe("s2", "", "sse", -1)
	topic.Publish(Message{Payload: []byte("a")})
	topic.Publish(Message{Payload: []byte("b")})
	stats := topic.Stats()
	if stats.Name != "test-topic" {
		t.Errorf("Name = %q, want test-topic", stats.Name)
	}
	if stats.MessageCount != 2 {
		t.Errorf("MessageCount = %d, want 2", stats.MessageCount)
	}
	if stats.SubscriberCount != 2 {
		t.Errorf("SubscriberCount = %d, want 2", stats.SubscriberCount)
	}
}
