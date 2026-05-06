// HTTP handlers that negotiate and hand off subscriber connections.
//
// These handlers are the bridge between the HTTP layer and the delivery layer.
// They:
//   1. Parse query parameters (group, from_offset)
//   2. Generate a unique subscriber ID
//   3. Delegate to delivery.ServeSSE or delivery.ServeWebSocket
//
// Why is subscriber ID generated here and not in the broker?
// The subscriber ID needs to be URL-friendly (for future use in a
// "disconnect subscriber" API) and human-readable in logs. Generating it
// here keeps the broker free of HTTP concerns. The broker just stores
// whatever ID it's given.
//
// Query parameters:
//   group=<string>       Consumer group ID. Omit for broadcast (no group).
//   from_offset=<int>    Replay from this absolute offset. Omit to start
//                        from tail (live messages only). Pass 0 to get all
//                        retained history.
// v2 change: passes metrics instance to delivery handlers and protocol string
// to broker.Subscribe for metrics labelling.

package api

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/GordenArcher/streamq/broker"
	"github.com/GordenArcher/streamq/delivery"
	"github.com/GordenArcher/streamq/metrics"
)

// SubscribeHandler handles both WebSocket and SSE subscription routes.
type SubscribeHandler struct {
	broker  *broker.Broker
	metrics *metrics.Metrics
}

// WebSocket handles GET /topics/{name}/subscribe/ws
func (h *SubscribeHandler) WebSocket(w http.ResponseWriter, r *http.Request) {
	topicName, groupID, fromOffset, err := parseSubscribeParams(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Verify the topic exists before attempting the WebSocket upgrade.
	// After upgrade, we can no longer write a normal HTTP error response.
	if _, ok := h.broker.GetTopic(topicName); !ok {
		writeError(w, http.StatusNotFound, "topic not found")
		return
	}

	subscriberID := generateSubscriberID("ws", topicName)

	delivery.ServeWebSocket(w, r, h.broker, h.metrics, topicName, subscriberID, groupID, fromOffset)
}

// SSE handles GET /topics/{name}/subscribe/sse
func (h *SubscribeHandler) SSE(w http.ResponseWriter, r *http.Request) {
	topicName, groupID, fromOffset, err := parseSubscribeParams(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if _, ok := h.broker.GetTopic(topicName); !ok {
		writeError(w, http.StatusNotFound, "topic not found")
		return
	}

	subscriberID := generateSubscriberID("sse", topicName)
	delivery.ServeSSE(w, r, h.broker, h.metrics, topicName, subscriberID, groupID, fromOffset)
}

// parseSubscribeParams extracts and validates shared query parameters for
// both WebSocket and SSE subscription routes.
func parseSubscribeParams(r *http.Request) (topicName, groupID string, fromOffset int64, err error) {
	topicName = r.PathValue("name")
	if topicName == "" {
		err = fmt.Errorf("topic name is required")
		return
	}

	groupID = r.URL.Query().Get("group")
	// groupID is optional, empty string means broadcast (no group)

	fromOffsetStr := r.URL.Query().Get("from_offset")
	if fromOffsetStr == "" {
		// No offset specified, start from the tail (live messages only).
		fromOffset = -1
	} else {
		fromOffset, err = strconv.ParseInt(fromOffsetStr, 10, 64)
		if err != nil {
			err = fmt.Errorf("from_offset must be a valid integer, got %q", fromOffsetStr)
			return
		}
		if fromOffset < 0 {
			err = fmt.Errorf("from_offset must be >= 0")
			return
		}
	}

	return
}

// generateSubscriberID creates a unique, human-readable ID for a subscriber.
// Format: <protocol>-<topic>-<unix-nanoseconds>
//
// Using nanoseconds avoids collisions in the common case of many subscribers
// connecting rapidly. For a production system, I'ld use a UUID library like google UUID.
func generateSubscriberID(protocol, topic string) string {
	return fmt.Sprintf("%s-%s-%d", protocol, topic, time.Now().UnixNano())
}
