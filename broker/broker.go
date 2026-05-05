// The Broker is the single source of truth for all topics in streamq.
// It owns the topic registry and delegates all per-topic operations to
// Topic methods.
//
// Why a separate Broker type instead of package-level functions and a global map?
// A struct with methods lets us:
//   1. Inject the broker into API handlers via dependency injection, no
//      global state, which makes testing trivial (create a new Broker per test).
//   2. Control access to the topic registry through a single mutex rather
//      than relying on callers to synchronise themselves.
//   3. Cleanly carry config (maxRetention) without passing it to every function.
//
// The Broker is created once in main.go and passed to the router. It lives
// for the lifetime of the process.

package broker

import (
	"fmt"
	"sync"
)

// Broker manages the lifecycle of all topics and provides the publish/subscribe
// interface used by HTTP handlers.
type Broker struct {
	// mu protects the topics map. Topic-level operations (Publish, Subscribe)
	// use the topic's own lock, so the broker lock is only held during topic
	// creation and deletion, very short critical sections.
	mu     sync.RWMutex
	topics map[string]*Topic

	// groups is the global consumer group registry shared across all topics.
	// It's owned by the Broker (not individual Topics) because group offset
	// state should survive a topic being recreated.
	groups *ConsumerGroupRegistry

	// maxRetention is passed to each new Topic at creation time.
	maxRetention int
}

// NewBroker creates a ready-to-use Broker with the given per-topic message
// retention limit. Panics if maxRetention <= 0 (programming error).
func NewBroker(maxRetention int) *Broker {
	if maxRetention <= 0 {
		panic("broker: maxRetention must be > 0")
	}

	return &Broker{
		topics:       make(map[string]*Topic),
		groups:       NewConsumerGroupRegistry(),
		maxRetention: maxRetention,
	}
}

// CreateTopic creates a new topic with the given name.
// Returns an error if the topic already exists — idempotent creation is
// a product decision; we choose to surface duplicates as errors so producers
// don't accidentally publish to unintended topics.
func (b *Broker) CreateTopic(name string) error {
	if name == "" {
		return fmt.Errorf("broker: topic name cannot be empty")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.topics[name]; exists {
		return fmt.Errorf("broker: topic %q already exists", name)
	}

	b.topics[name] = NewTopic(name, b.maxRetention)
	return nil
}

// DeleteTopic removes a topic and disconnects all its subscribers by closing
// their channels. Also purges consumer group state for the topic.
// Returns an error if the topic does not exist.
func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	topic, exists := b.topics[name]
	if !exists {
		return fmt.Errorf("broker: topic %q not found", name)
	}

	// Unsubscribe everyone, this closes their channels and signals delivery
	// goroutines to stop. We collect IDs first to avoid mutating the map
	// while iterating it inside Unsubscribe.
	topic.mu.RLock()
	ids := make([]string, 0, len(topic.subscribers))
	for id := range topic.subscribers {
		ids = append(ids, id)
	}
	topic.mu.RUnlock()

	for _, id := range ids {
		topic.Unsubscribe(id)
	}

	// Purge consumer group offsets for this topic.
	b.groups.PurgeTopic(name)

	delete(b.topics, name)
	return nil
}

// GetTopic returns the Topic for the given name.
// The second return value indicates whether the topic was found.
// Callers should check ok before using the topic.
func (b *Broker) GetTopic(name string) (*Topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	t, ok := b.topics[name]
	return t, ok
}

// ListTopics returns a snapshot of stats for all topics.
// Returns a slice (never nil) so the API can always serialise to [].
func (b *Broker) ListTopics() []TopicStats {
	b.mu.RLock()
	defer b.mu.RUnlock()

	stats := make([]TopicStats, 0, len(b.topics))
	for _, t := range b.topics {
		stats = append(stats, t.Stats())
	}
	return stats
}

// Publish appends a message to the named topic and fans it out to subscribers.
// Returns the assigned offset.
func (b *Broker) Publish(topicName string, payload []byte) (int64, error) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return 0, fmt.Errorf("broker: topic %q not found", topicName)
	}

	msg := Message{
		Topic:   topicName,
		Payload: payload,
		// ID and Timestamp are set here, the broker is the authority on
		// when a message was received, not the producer.
	}

	// Generate a simple unique ID. In production you'd use a UUID library;
	// for v1 we use a timestamp-based approach via the store's offset.
	// The offset assigned by topic.Publish becomes the canonical ID reference.
	offset, err := topic.Publish(msg)
	if err != nil {
		return 0, err
	}

	return offset, nil
}

// Subscribe registers a consumer on the named topic.
// groupID can be empty for broadcast (no group) subscriptions.
// fromOffset controls replay: pass -1 to start from the tail (live only).
func (b *Broker) Subscribe(topicName, subscriberID, groupID string, fromOffset int64) (*Subscriber, error) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return nil, fmt.Errorf("broker: topic %q not found", topicName)
	}

	// If the subscriber is in a group and hasn't specified an explicit offset,
	// use the group's committed offset so it picks up where the group left off.
	// This is the core consumer group behaviour: a new instance of a group
	// member doesn't restart from zero — it continues from the last commit.
	if groupID != "" && fromOffset < 0 {
		committed := b.groups.CommittedOffset(topicName, groupID)
		if committed >= 0 {
			// Start from the message after the last committed one.
			fromOffset = committed + 1
		}
	}

	return topic.Subscribe(subscriberID, groupID, fromOffset)
}

// CommitOffset advances the consumer group's committed offset.
// Called by delivery handlers after successfully sending a message.
func (b *Broker) CommitOffset(topicName, groupID string, offset int64) {
	if groupID == "" {
		return // ungrouped subscribers don't track offsets
	}
	b.groups.Commit(topicName, groupID, offset)
}

// Unsubscribe removes a subscriber from a topic.
// Safe to call even if the topic has been deleted.
func (b *Broker) Unsubscribe(topicName, subscriberID string) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return
	}
	topic.Unsubscribe(subscriberID)
}
