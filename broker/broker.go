// The Broker manages the lifecycle of all topics.
//
// v3 changes:
//   - Accepts a StoreFactory function so the correct store backend
//     (memory or WAL) is created per topic without the broker importing
//     config directly. Keeps broker decoupled from config.
//   - CommitOffset is now called explicitly by delivery handlers only when
//     the subscriber sends an ack (WAL mode), not auto-committed on send.
//     In memory mode, auto-commit is preserved for backwards compatibility.
//   - DeleteTopic closes the topic's store (no-op for memory, flushes+closes
//     file handles for WAL).

package broker

import (
	"fmt"
	"sync"
	"time"

	"github.com/GordenArcher/streamq/metrics"
	"github.com/GordenArcher/streamq/store"
)

// StoreFactory is a function that creates a new Store for a given topic name.
// The broker calls it each time a new topic is created.
//
// Why a factory function instead of passing a store directly?
// Each topic needs its own independent store instance (separate file directory
// for WAL, separate memory slice for MemoryLog). A factory lets the broker
// create per-topic stores without knowing anything about how they're built,
// all that logic lives in main.go where config is available.
type StoreFactory func(topicName string) (store.Store, error)

// Broker manages the lifecycle of all topics.
type Broker struct {
	mu           sync.RWMutex
	topics       map[string]*Topic
	groups       *ConsumerGroupRegistry
	m            *metrics.Metrics
	storeFactory StoreFactory
}

// NewBroker creates a ready-to-use Broker.
// storeFactory is called for each new topic to create its backing store.
// m may be nil, metrics calls are nil-guarded throughout.
func NewBroker(storeFactory StoreFactory, m *metrics.Metrics) *Broker {
	if storeFactory == nil {
		panic("broker: storeFactory cannot be nil")
	}
	return &Broker{
		topics:       make(map[string]*Topic),
		groups:       NewConsumerGroupRegistry(),
		m:            m,
		storeFactory: storeFactory,
	}
}

// CreateTopic creates a new topic, using the storeFactory to initialise
// its backing store. Returns an error if the topic already exists.
func (b *Broker) CreateTopic(name string) error {
	if name == "" {
		return fmt.Errorf("broker: topic name cannot be empty")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.topics[name]; exists {
		return fmt.Errorf("broker: topic %q already exists", name)
	}

	// Create the store for this topic via the injected factory.
	// For memory mode: creates a new MemoryLog.
	// For WAL mode: creates/opens the topic's segment directory.
	s, err := b.storeFactory(name)
	if err != nil {
		return fmt.Errorf("broker: create store for topic %q: %w", name, err)
	}

	b.topics[name] = NewTopic(name, s, b.m)
	return nil
}

// DeleteTopic removes a topic, disconnects all subscribers, and closes
// the topic's store (flushing and syncing WAL segments if applicable).
func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	topic, exists := b.topics[name]
	if !exists {
		return fmt.Errorf("broker: topic %q not found", name)
	}

	// Unsubscribe all active subscribers first.
	topic.mu.RLock()
	ids := make([]string, 0, len(topic.subscribers))
	for id := range topic.subscribers {
		ids = append(ids, id)
	}
	topic.mu.RUnlock()

	for _, id := range ids {
		topic.Unsubscribe(id)
	}

	// Close the store, no-op for memory, flushes+closes file handles for WAL.
	if err := topic.log.Close(); err != nil {
		fmt.Printf("broker: close store for topic %q: %v\n", name, err)
	}

	if b.m != nil {
		b.m.TopicMessageCount.DeleteLabelValues(name)
	}

	b.groups.PurgeTopic(name)
	delete(b.topics, name)
	return nil
}

// GetTopic returns the Topic for the given name.
func (b *Broker) GetTopic(name string) (*Topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, ok := b.topics[name]
	return t, ok
}

// ListTopics returns a stats snapshot for all topics.
func (b *Broker) ListTopics() []TopicStats {
	b.mu.RLock()
	defer b.mu.RUnlock()
	stats := make([]TopicStats, 0, len(b.topics))
	for _, t := range b.topics {
		stats = append(stats, t.Stats())
	}
	return stats
}

// Publish appends a message to the named topic and fans it out.
func (b *Broker) Publish(topicName string, payload []byte) (int64, error) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return 0, fmt.Errorf("broker: topic %q not found", topicName)
	}

	msg := Message{
		Topic:     topicName,
		Payload:   payload,
		Timestamp: time.Now().UTC(),
	}

	offset, err := topic.Publish(msg)
	if err != nil {
		return 0, err
	}

	if b.m != nil {
		b.m.MessagesPublishedTotal.WithLabelValues(topicName).Inc()
	}

	return offset, nil
}

// Subscribe registers a consumer on the named topic.
func (b *Broker) Subscribe(topicName, subscriberID, groupID, protocol string, fromOffset int64) (*Subscriber, error) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return nil, fmt.Errorf("broker: topic %q not found", topicName)
	}

	if groupID != "" && fromOffset < 0 {
		committed := b.groups.CommittedOffset(topicName, groupID)
		if committed >= 0 {
			fromOffset = committed + 1
		}
	}

	return topic.Subscribe(subscriberID, groupID, protocol, fromOffset)
}

// CommitOffset advances the consumer group's committed offset and updates
// the lag metric. Called by delivery handlers:
//   - SSE: auto-called after each successful send (at-most-once)
//   - WebSocket: called only when the client sends an explicit ack frame
//     (at-least-once when used with WAL storage)
func (b *Broker) CommitOffset(topicName, groupID string, offset int64) {
	if groupID == "" {
		return
	}
	b.groups.Commit(topicName, groupID, offset)

	if b.m != nil {
		topic, ok := b.GetTopic(topicName)
		if ok {
			latest := topic.log.LatestOffset()
			committed := b.groups.CommittedOffset(topicName, groupID)
			if latest >= 0 && committed >= 0 {
				lag := float64(latest - committed)
				if lag < 0 {
					lag = 0
				}
				b.m.ConsumerGroupLag.WithLabelValues(topicName, groupID).Set(lag)
			}
		}
	}
}

// Unsubscribe removes a subscriber from a topic.
func (b *Broker) Unsubscribe(topicName, subscriberID string) {
	topic, ok := b.GetTopic(topicName)
	if !ok {
		return
	}
	topic.Unsubscribe(subscriberID)
}

// Shutdown gracefully closes all topic stores.
// Called from main.go on SIGINT/SIGTERM before the process exits.
// For WAL mode this ensures all buffered writes are flushed and synced
// to disk before the process dies, prevents data loss on graceful shutdown.
func (b *Broker) Shutdown() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for name, topic := range b.topics {
		if err := topic.log.Close(); err != nil {
			fmt.Printf("broker: shutdown close store for %q: %v\n", name, err)
		}
	}
}
