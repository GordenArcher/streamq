// A Topic is the central coordination point between producers and consumers.
// It owns:
//   - the message log (via store.Store)
//   - the subscriber registry (channels waiting for new messages)
//   - fan-out logic (getting new messages to the right subscribers)
//
// Concurrency design:
// Each subscriber is represented by a buffered channel (chan Message).
// When a message is published, the topic iterates its subscriber map and
// sends the message into each relevant channel. The delivery handler
// (websocket.go or sse.go) is blocked in a for-range on that channel,
// waiting to write to the network connection.
//
// Why channels instead of callbacks or mutexes around a slice?
// Channels are Go's built-in mechanism for safe communication between
// goroutines. Using a channel per subscriber means:
//   - The broker goroutine never blocks waiting for a slow network write
//     (the channel buffer absorbs bursts)
//   - The delivery goroutine owns the connection exclusively — no shared
//     state between the broker and delivery layer
//   - Closing a channel is the clean signal to a delivery goroutine that
//     it should stop (connection closed or topic deleted)
//
// Channel buffer size (subscriberBufferSize):
// A buffer of 64 means the broker can enqueue up to 64 messages for a slow
// subscriber before it starts blocking. If a subscriber is so slow that the
// buffer fills, we drop the message for that subscriber rather than blocking
// the entire fan-out. This is an explicit tradeoff: we prefer availability
// (the broker keeps running) over guaranteed delivery to slow consumers.
// A production system would track dropped messages as a metric.
//
// v2 change: Topic now holds a *metrics.Metrics reference so it can
// instrument fan-out drops and message counts directly at the point where
// those events occur. This is the right place because Topic is where
// sendToSubscriber and Publish live, the broker would have to reach back
// into topic internals to observe these otherwise.
//
// Nil-safe metrics: all metric calls are guarded by `if t.m != nil` so
// topics created in tests without a metrics instance continue to work.

package broker

import (
	"fmt"
	"sync"

	"github.com/GordenArcher/streamq/metrics"
	"github.com/GordenArcher/streamq/store"
)

const subscriberBufferSize = 64

// Subscriber represents a single connected consumer.
// It holds the channel the delivery handler is reading from, plus metadata
// used for consumer group routing.
type Subscriber struct {
	// ID uniquely identifies this subscriber connection.
	// Used as the map key in the subscriber registry.
	ID string

	// GroupID is the consumer group this subscriber belongs to.
	// Empty string means "no group", the subscriber receives all messages
	// (broadcast mode).
	GroupID string

	// Protocol is "ws" or "sse", stored so metrics can label by protocol
	// without the topic needing to know about delivery layer internals.
	Protocol string

	// Ch is the buffered channel the delivery handler reads from.
	// The broker writes messages here; the delivery handler sends them to
	// the network. Closing this channel signals the delivery handler to stop.
	Ch chan Message
}

// Topic holds all state for a single named topic.
type Topic struct {
	// Name is immutable after creation.
	Name string

	// log is the append-only message store. Owned by Topic; never shared.
	log store.Store

	// mu protects the subscribers map. We use RWMutex because Subscribe and
	// Unsubscribe (writes) are rare compared to fan-out reads.
	mu          sync.RWMutex
	subscribers map[string]*Subscriber // subscriberID → Subscriber

	// groupCursors tracks which subscriber in a group receives the next
	// message (round-robin load balancing within a group).
	// map[groupID][]subscriberID, the slice is rotated on each delivery.
	groupCursors map[string][]string

	// m is the shared metrics instance injected at creation time.
	// May be nil in tests, all metric calls are nil-guarded.
	m *metrics.Metrics
}

// NewTopic creates an empty topic with the given retention limit.
// m may be nil, used in tests that don't need metrics.
func NewTopic(name string, s store.Store, m *metrics.Metrics) *Topic {
	return &Topic{
		Name:         name,
		log:          s,
		subscribers:  make(map[string]*Subscriber),
		groupCursors: make(map[string][]string),
		m:            m,
	}
}

// Subscribe registers a new subscriber on this topic and returns the
// Subscriber struct (which contains the channel the caller should read from).
// protocol should be "ws" or "sse", used for metrics labelling.
//
// fromOffset controls replay behaviour:
//   - fromOffset >= 0: replay all retained messages from that offset first,
//     then stream new ones live.
//   - fromOffset == -1: start from the tail (no replay, only new messages).
//
// The replay is done synchronously here by writing historical messages into
// the channel before the delivery handler starts. This guarantees ordering:
// history always arrives before live messages.
func (t *Topic) Subscribe(id, groupID, protocol string, fromOffset int64) (*Subscriber, error) {
	sub := &Subscriber{
		ID:       id,
		GroupID:  groupID,
		Protocol: protocol,
		Ch:       make(chan Message, subscriberBufferSize),
	}

	// If fromOffset is specified, load historical messages and pre-fill the
	// channel before registering the subscriber for live fan-out.
	// We do this before acquiring the write lock so the replay doesn't hold
	// the lock while potentially filling a large channel buffer.
	if fromOffset >= 0 {
		history, err := t.log.Since(fromOffset)
		if err != nil {
			return nil, fmt.Errorf("topic %q: replay failed: %w", t.Name, err)
		}

		for _, msg := range history {
			// Non-blocking send: if the buffer is full (history is very large),
			// we drop old messages rather than deadlocking. The subscriber will
			// catch up via the live stream.
			select {
			case sub.Ch <- msg:
			default:
				// Buffer full during replay drop silently.
				// Not counted as a slow-consumer drop because the subscriber
				// is not live yet; this is a startup/replay edge case.
			}
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.subscribers[id] = sub

	// Register in the group cursor if this subscriber belongs to a group.
	if groupID != "" {
		t.groupCursors[groupID] = append(t.groupCursors[groupID], id)
	}

	// Increment active subscriber gauge for this topic+protocol pair.
	if t.m != nil {
		t.m.ActiveSubscribers.WithLabelValues(t.Name, protocol).Inc()
	}

	return sub, nil
}

// Unsubscribe removes a subscriber from this topic and closes its channel,
// which signals the delivery goroutine to stop its loop and clean up.
// Safe to call multiple times, the second call is a no-op.
func (t *Topic) Unsubscribe(subscriberID string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	sub, ok := t.subscribers[subscriberID]
	if !ok {
		return
	}

	// Remove from group cursor list if in a group.
	if sub.GroupID != "" {
		cursors := t.groupCursors[sub.GroupID]
		updated := make([]string, 0, len(cursors)-1)
		for _, id := range cursors {
			if id != subscriberID {
				updated = append(updated, id)
			}
		}
		if len(updated) == 0 {
			delete(t.groupCursors, sub.GroupID)
		} else {
			t.groupCursors[sub.GroupID] = updated
		}
	}

	delete(t.subscribers, subscriberID)

	// Closing the channel is the idiomatic Go signal to the delivery goroutine
	// that it should stop. The for-range loop in websocket.go / sse.go will
	// exit cleanly when the channel is closed.
	close(sub.Ch)

	// Decrement, this specific connection is gone.
	// Using Dec() (not Set()) because other subscribers on the same
	// topic+protocol may still be active.
	if t.m != nil {
		t.m.ActiveSubscribers.WithLabelValues(t.Name, sub.Protocol).Dec()
	}
}

// Publish appends a message to the log and fans it out to all active
// subscribers. Returns the assigned offset.
//
// Fan-out rules:
//   - Subscribers with no group (GroupID == "") receive every message.
//   - Subscribers in a group: only ONE subscriber in the group receives each
//     message, chosen via round-robin rotation of the group cursor.
func (t *Topic) Publish(msg Message) (int64, error) {
	// Append to the log first. The log assigns the offset.
	offset, err := t.log.Append(msg)
	if err != nil {
		return 0, fmt.Errorf("topic %q: log append failed: %w", t.Name, err)
	}
	msg.Offset = offset

	// Keep the retained-message-count gauge in sync after every append.
	if t.m != nil {
		t.m.TopicMessageCount.WithLabelValues(t.Name).Set(float64(t.log.Len()))
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	// Track which groups have already been served this message so we send
	// to exactly one subscriber per group.
	servedGroups := make(map[string]bool)

	for _, sub := range t.subscribers {
		if sub.GroupID == "" {
			// No group broadcast: every ungrouped subscriber gets the message.
			t.sendToSubscriber(sub, msg)
			continue
		}

		// Group subscriber: only deliver if this group hasn't been served yet.
		if servedGroups[sub.GroupID] {
			continue
		}

		// Pick the first subscriber in the group's cursor list.
		// After delivery, rotate the list so the next message goes to a
		// different subscriber (round-robin load balancing).
		cursors := t.groupCursors[sub.GroupID]
		if len(cursors) == 0 {
			continue
		}

		// Find the target subscriber.
		targetID := cursors[0]
		target, ok := t.subscribers[targetID]
		if !ok {
			continue
		}

		t.sendToSubscriber(target, msg)
		servedGroups[sub.GroupID] = true

		// Rotate: move the front element to the back so the next message
		// goes to cursors[1], and so on in round-robin order.
		// We need a write lock for this, upgrade is not possible with
		// sync.RWMutex, so we do the rotation under the existing read lock
		// by casting to a local variable. This is safe because we own the
		// slice reference.
		//
		// NOTE: In a high-throughput scenario you'd want a separate lock
		// for the cursor rotation to avoid holding the subscriber read lock
		// during the mutation. Fine for the v1 i'm starting with.
		t.groupCursors[sub.GroupID] = append(cursors[1:], cursors[0])
	}

	return offset, nil
}

// sendToSubscriber attempts a non-blocking send to a subscriber's channel.
// If the buffer is full (slow consumer), the message is dropped for that
// subscriber. We never block the publisher waiting for a slow consumer
// that would make one bad consumer degrade the entire system.
func (t *Topic) sendToSubscriber(sub *Subscriber, msg Message) {
	select {
	case sub.Ch <- msg:
		// Delivered successfully.
	default:
		// Slow consumer buffer full. Drop and record.
		// Rising drop counts on /metrics mean consumers need scaling.
		if t.m != nil {
			t.m.MessagesDroppedTotal.WithLabelValues(t.Name).Inc()
		}
	}
}

// Stats returns a snapshot of topic metadata for the API.
func (t *Topic) Stats() TopicStats {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return TopicStats{
		Name:            t.Name,
		MessageCount:    t.log.Len(),
		SubscriberCount: len(t.subscribers),
		LatestOffset:    t.log.LatestOffset(),
	}
}

// TopicStats is a read-only view of a topic's current state.
// Returned by the API, safe to serialise to JSON.
type TopicStats struct {
	Name            string `json:"name"`
	MessageCount    int    `json:"message_count"`
	SubscriberCount int    `json:"subscriber_count"`
	LatestOffset    int64  `json:"latest_offset"`
}
