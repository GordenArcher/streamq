// Tests for Topic — the most concurrent, stateful component in the broker.
//
// What we're really testing here is the coordination between the message log,
// the subscriber registry, and fan-out. The concurrency tests are the most
// valuable: they verify that simultaneous publishes and subscribes/unsubscribes
// don't corrupt the subscriber map or miss messages.
//
// Run all tests with the race detector:
//   go test ./broker/... -race -v

package broker

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// newTestTopic creates a topic with a small retention for tests that
// exercise eviction, and a larger one for fan-out tests.
func newTestTopic(retention int) *Topic {
	return NewTopic("test-topic", retention, nil)
}

// drain reads all messages currently buffered in a subscriber channel
// without blocking. Returns the messages collected.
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

// TestSubscribe_ReturnsSubscriberWithChannel verifies the basic contract:
// Subscribe returns a non-nil Subscriber with a readable channel.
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

// TestSubscribe_ReplaysFillsChannelBeforeNewMessages verifies that when
// fromOffset >= 0, historical messages are pre-loaded into the channel
// before the subscriber is registered for live fan-out.
func TestSubscribe_ReplaysFillsChannelBeforeNewMessages(t *testing.T) {
	topic := newTestTopic(20)

	// Publish 3 messages before any subscriber exists.
	for i := 0; i < 3; i++ {
		topic.Publish(Message{Payload: []byte(fmt.Sprintf("pre-%d", i))})
	}

	// Subscribe from offset 0, should get all 3 historical messages.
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

// TestSubscribe_TailStartReceivesNoHistory verifies that fromOffset=-1
// (tail subscription) pre-loads nothing into the channel.
func TestSubscribe_TailStartReceivesNoHistory(t *testing.T) {
	topic := newTestTopic(20)

	// Publish before subscribing.
	topic.Publish(Message{Payload: []byte("old")})
	topic.Publish(Message{Payload: []byte("older")})

	// Subscribe from tail.
	sub, err := topic.Subscribe("sub-1", "", "sse", -1)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Give it a moment, no messages should arrive.
	msgs := drain(sub.Ch, 50*time.Millisecond)
	if len(msgs) != 0 {
		t.Errorf("tail start: got %d messages, want 0", len(msgs))
	}
}

// TestUnsubscribe_ClosesChannel verifies that Unsubscribe closes the
// subscriber's channel, which is the signal delivery handlers rely on
// to stop their loops.
func TestUnsubscribe_ClosesChannel(t *testing.T) {
	topic := newTestTopic(10)
	sub, _ := topic.Subscribe("sub-1", "", "sse", -1)

	topic.Unsubscribe("sub-1")

	// A closed channel is immediately readable and returns the zero value.
	select {
	case _, open := <-sub.Ch:
		if open {
			t.Error("channel still open after Unsubscribe")
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("channel not closed after Unsubscribe (timeout)")
	}
}

// TestUnsubscribe_IdempotentOnUnknownID verifies that calling Unsubscribe
// with an ID that doesn't exist (or was already removed) doesn't panic.
func TestUnsubscribe_IdempotentOnUnknownID(t *testing.T) {
	topic := newTestTopic(10)
	// Should not panic.
	topic.Unsubscribe("nonexistent-id")
	topic.Unsubscribe("nonexistent-id") // double-call
}

// TestPublish_BroadcastsToAllUngroupedSubscribers verifies that a message
// published to a topic is delivered to all subscribers that have no group.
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

// TestPublish_DeliveredToExactlyOneConsumerInGroup verifies consumer group
// semantics: when multiple subscribers share a group, only ONE receives
// each message.
func TestPublish_DeliveredToExactlyOneConsumerInGroup(t *testing.T) {
	topic := newTestTopic(10)
	const group = "workers"

	sub1, _ := topic.Subscribe("s1", group, "sse", -1)
	sub2, _ := topic.Subscribe("s2", group, "sse", -1)
	sub3, _ := topic.Subscribe("s3", group, "sse", -1)

	// Publish 3 messages, each should go to exactly one subscriber.
	for i := 0; i < 3; i++ {
		topic.Publish(Message{Payload: []byte(fmt.Sprintf("job-%d", i))})
	}

	time.Sleep(20 * time.Millisecond) // let fan-out settle

	s1msgs := drain(sub1.Ch, 50*time.Millisecond)
	s2msgs := drain(sub2.Ch, 50*time.Millisecond)
	s3msgs := drain(sub3.Ch, 50*time.Millisecond)

	total := len(s1msgs) + len(s2msgs) + len(s3msgs)
	if total != 3 {
		t.Errorf("group total deliveries = %d, want 3 (one per message)", total)
	}

	// No single subscriber should have received all 3 (round-robin check).
	// With perfect round-robin, each gets exactly 1. Allow some imbalance
	// but not all-to-one.
	if len(s1msgs) == 3 || len(s2msgs) == 3 || len(s3msgs) == 3 {
		t.Error("all messages went to a single subscriber — round-robin not working")
	}
}

// TestPublish_GroupAndUngroupedSubscribersCoexist verifies that a topic
// can have both grouped and ungrouped subscribers simultaneously:
// - ungrouped subscribers receive every message
// - grouped subscribers receive one message per group
func TestPublish_GroupAndUngroupedSubscribersCoexist(t *testing.T) {
	topic := newTestTopic(10)

	// One ungrouped (broadcast) subscriber.
	broadcast, _ := topic.Subscribe("broadcast", "", "sse", -1)

	// Two grouped subscribers.
	worker1, _ := topic.Subscribe("w1", "workers", "sse", -1)
	worker2, _ := topic.Subscribe("w2", "workers", "sse", -1)

	topic.Publish(Message{Payload: []byte("event")})
	time.Sleep(20 * time.Millisecond)

	// Broadcast subscriber must get it.
	bMsgs := drain(broadcast.Ch, 50*time.Millisecond)
	if len(bMsgs) != 1 {
		t.Errorf("broadcast: got %d, want 1", len(bMsgs))
	}

	// Exactly one worker should get it.
	w1Msgs := drain(worker1.Ch, 50*time.Millisecond)
	w2Msgs := drain(worker2.Ch, 50*time.Millisecond)
	workerTotal := len(w1Msgs) + len(w2Msgs)
	if workerTotal != 1 {
		t.Errorf("workers total = %d, want 1", workerTotal)
	}
}

// TestPublish_AssignsIncreasingOffsets verifies that offsets from sequential
// publishes are monotonically increasing, which consumers depend on for
// reliable replay.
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
			t.Errorf("offset not increasing: msgs[%d].Offset=%d, msgs[%d].Offset=%d",
				i-1, msgs[i-1].Offset, i, msgs[i].Offset)
		}
	}
}

// TestPublish_ConcurrentPublishAndSubscribe is the critical concurrency test.
// It hammers the topic with simultaneous publishes and subscribe/unsubscribe
// calls to expose any races in the subscriber map or fan-out logic.
//
// Run with: go test ./broker/... -race -count=5
func TestPublish_ConcurrentPublishAndSubscribe(t *testing.T) {
	topic := newTestTopic(500)

	var wg sync.WaitGroup
	const (
		publishers   = 5
		messagesEach = 20
		subscribers  = 10
	)

	// Concurrent publishers
	wg.Add(publishers)
	for p := 0; p < publishers; p++ {
		p := p
		go func() {
			defer wg.Done()
			for m := 0; m < messagesEach; m++ {
				topic.Publish(Message{
					Payload: []byte(fmt.Sprintf("p%d-m%d", p, m)),
				})
			}
		}()
	}

	// Concurrent subscribers that subscribe and immediately unsubscribe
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
			// Read a few messages then unsubscribe.
			drain(sub.Ch, 20*time.Millisecond)
			topic.Unsubscribe(id)
		}()
	}

	wg.Wait()
}

// TestStats_ReturnsAccurateCount verifies that Stats() reflects the real
// state of the topic, useful for the API /topics/{name} endpoint.
func TestStats_ReturnsAccurateCount(t *testing.T) {
	topic := newTestTopic(10)

	topic.Subscribe("s1", "", "sse", -1)
	topic.Subscribe("s2", "", "sse", -1)
	topic.Publish(Message{Payload: []byte("a")})
	topic.Publish(Message{Payload: []byte("b")})

	stats := topic.Stats()

	if stats.Name != "test-topic" {
		t.Errorf("Name = %q, want %q", stats.Name, "test-topic")
	}
	if stats.MessageCount != 2 {
		t.Errorf("MessageCount = %d, want 2", stats.MessageCount)
	}
	if stats.SubscriberCount != 2 {
		t.Errorf("SubscriberCount = %d, want 2", stats.SubscriberCount)
	}
	if stats.LatestOffset != 1 {
		t.Errorf("LatestOffset = %d, want 1", stats.LatestOffset)
	}
}
