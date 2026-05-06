// Defines and registers all Prometheus metrics for streamq.
//
// Design: a single package-level Registry and pre-registered metric vars.
// Why not use the default prometheus.DefaultRegisterer?
// Using a custom registry means:
//   - Tests can create isolated registries without metrics bleeding between runs
//   - We have explicit control over what gets exposed — no accidental Go runtime
//     metrics showing up unless we choose to include them
//   - The broker receives the Registry via dependency injection, keeping it
//     testable and free of package-level global state
//
// Metric naming convention: streamq_<subsystem>_<name>_<unit>
// This follows Prometheus best practices:
//   - Prefix with the app name (streamq) so metrics are namespaced in Grafana
//   - Use _total suffix for counters (Prometheus convention, auto-added by
//     the client library for Counter types)
//   - Use snake_case throughout
//
// Label strategy:
// Labels add dimensions to metrics but have a cost — high cardinality labels
// (e.g. per-message-ID) can OOM a Prometheus server. Our labels are all
// low-cardinality: topic names (bounded by the user), protocol (ws/sse),
// group names (bounded by the user). This is safe.

package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics holds all Prometheus metric collectors for streamq.
// Passed to the broker and delivery layer via dependency injection.
type Metrics struct {
	// MessagesPublishedTotal counts every successful message publish.
	// Labels: topic
	// Use: increment in broker.Publish after log append succeeds.
	MessagesPublishedTotal *prometheus.CounterVec

	// MessagesDeliveredTotal counts every message successfully written
	// to a subscriber connection.
	// Labels: topic, protocol (ws|sse)
	// Use: increment in delivery handlers after each successful write.
	MessagesDeliveredTotal *prometheus.CounterVec

	// MessagesDroppedTotal counts messages dropped because a subscriber's
	// channel buffer was full (slow consumer).
	// Labels: topic
	// Use: increment in topic.sendToSubscriber on the default case.
	// This is a critical operational metric, rising drops mean consumers
	// are falling behind and need scaling or the topic needs rate limiting.
	MessagesDroppedTotal *prometheus.CounterVec

	// ActiveSubscribers is the current number of live subscriber connections.
	// Labels: topic, protocol (ws|sse)
	// Use: Inc on subscribe, Dec on unsubscribe/disconnect.
	// Gauge (not counter) because it goes up AND down.
	ActiveSubscribers *prometheus.GaugeVec

	// ConsumerGroupLag is the difference between the topic's latest offset
	// and a consumer group's committed offset.
	// Labels: topic, group
	// Formula: latest_offset, committed_offset
	// Use: set in broker.CommitOffset and when new messages are published.
	//
	// This is the most operationally important metric in any message broker.
	// A lag of 0 means the group is caught up. A growing lag means the
	// consumer is processing slower than messages arrive, you need more
	// consumer instances or faster processing logic.
	ConsumerGroupLag *prometheus.GaugeVec

	// TopicMessageCount is the current number of retained messages per topic.
	// Labels: topic
	// Use: set after every publish and after eviction.
	// Gives visibility into how close each topic is to its retention cap.
	TopicMessageCount *prometheus.GaugeVec

	// Registry is the Prometheus registry all metrics are registered with.
	// Exposed so the HTTP handler can call promhttp.HandlerFor(Registry, ...).
	Registry *prometheus.Registry
}

// New creates a new Metrics instance, registers all collectors with a fresh
// Prometheus registry, and returns it ready to use.
//
// Panics if any metric fails to register, this would be a programming error
// (duplicate name, invalid label) caught at startup, not a runtime condition.
func New() *Metrics {
	registry := prometheus.NewRegistry()

	m := &Metrics{
		MessagesPublishedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "streamq_messages_published_total",
				Help: "Total number of messages successfully published to a topic.",
			},
			[]string{"topic"},
		),

		MessagesDeliveredTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "streamq_messages_delivered_total",
				Help: "Total number of messages successfully delivered to a subscriber connection.",
			},
			[]string{"topic", "protocol"},
		),

		MessagesDroppedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "streamq_messages_dropped_total",
				Help: "Total number of messages dropped due to a full subscriber channel buffer (slow consumer).",
			},
			[]string{"topic"},
		),

		ActiveSubscribers: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "streamq_active_subscribers",
				Help: "Current number of active subscriber connections, by topic and protocol.",
			},
			[]string{"topic", "protocol"},
		),

		ConsumerGroupLag: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "streamq_consumer_group_lag",
				Help: "Number of messages a consumer group is behind the latest offset on a topic. 0 means caught up.",
			},
			[]string{"topic", "group"},
		),

		TopicMessageCount: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "streamq_topic_message_count",
				Help: "Current number of retained messages per topic.",
			},
			[]string{"topic"},
		),

		Registry: registry,
	}

	// Register all collectors with our custom registry.
	// MustRegister panics on duplicate registration or invalid metric, we
	// want this to blow up at startup (in New()) rather than silently failing
	// during the first scrape.
	registry.MustRegister(
		m.MessagesPublishedTotal,
		m.MessagesDeliveredTotal,
		m.MessagesDroppedTotal,
		m.ActiveSubscribers,
		m.ConsumerGroupLag,
		m.TopicMessageCount,
	)

	// Also register Go runtime metrics (GC, goroutine count, memory).
	// These are standard and expected by Prometheus operators, they help
	// correlate application behaviour with runtime health.
	registry.MustRegister(
		prometheus.NewGoCollector(),
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
	)

	return m
}
