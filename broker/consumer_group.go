// Implements consumer group semantics for streamq.
//
// What is a consumer group?
// In Kafka, a consumer group is a set of consumers that collectively consume
// a topic. The key rule: each message is delivered to exactly ONE consumer
// within a group, but ALL groups receive every message independently.
//
// Example:
//   Topic: "payments"
//   Group "billing"  → consumers B1, B2  (only one of them gets each message)
//   Group "analytics" → consumers A1      (gets every message independently)
//
// Why does this matter?
// Without groups, you'd have to choose between fan-out (all consumers get
// everything, good for broadcast) or competing consumers (one consumer gets
// each message, good for work queues). Groups give you both at once:
// fan-out between groups, competing consumers within a group.
//
// Our implementation:
// We track the "committed offset" per group, the offset of the last message
// successfully delivered to that group. When a new consumer in the group
// connects, it starts from the committed offset, not from the beginning.
// This prevents reprocessing after reconnects.

package broker

import "sync"

// ConsumerGroupRegistry tracks committed offsets for all consumer groups
// across all topics.
//
// Structure: map[topicName]map[groupID]committedOffset
//
// Why nested maps instead of a flat map[topicName+groupID]offset?
// Nested maps make it easy to delete all group state for a topic when the
// topic is deleted, without scanning every key in a flat map.
type ConsumerGroupRegistry struct {
	mu     sync.Mutex
	groups map[string]map[string]int64 // topic → groupID → offset
}

// NewConsumerGroupRegistry creates an empty registry.
func NewConsumerGroupRegistry() *ConsumerGroupRegistry {
	return &ConsumerGroupRegistry{
		groups: make(map[string]map[string]int64),
	}
}

// CommittedOffset returns the last committed offset for a group on a topic.
// Returns -1 if the group has never committed (brand new group), the caller
// should treat -1 as "start from the beginning of retained history" or
// "start from the tail", depending on subscription mode.
func (r *ConsumerGroupRegistry) CommittedOffset(topic, groupID string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	topicGroups, ok := r.groups[topic]
	if !ok {
		return -1
	}

	offset, ok := topicGroups[groupID]
	if !ok {
		return -1
	}

	return offset
}

// Commit records that a group has successfully processed all messages up to
// and including the given offset on the given topic.
//
// Why explicit commits instead of auto-commit?
// Auto-commit (advancing the offset as soon as the message is sent to the
// consumer) risks data loss: if the consumer crashes between receiving and
// processing the message, it never gets redelivered. Explicit commits let
// the consumer decide when it's safe to advance. In our v1 we commit
// immediately on delivery for simplicity, but the interface is designed so
// you can make commits explicit later without changing the registry API.
func (r *ConsumerGroupRegistry) Commit(topic, groupID string, offset int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.groups[topic]; !ok {
		r.groups[topic] = make(map[string]int64)
	}

	// Only advance the offset, never go backwards.
	// A consumer could theoretically send an old offset due to a bug or race;
	// we silently ignore it to preserve at-least-once delivery guarantees.
	if offset > r.groups[topic][groupID] {
		r.groups[topic][groupID] = offset
	}
}

// PurgeTopic removes all group state for a deleted topic.
// Called by the broker when a topic is deleted to free memory.
func (r *ConsumerGroupRegistry) PurgeTopic(topic string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.groups, topic)
}
