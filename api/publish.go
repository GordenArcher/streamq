// HTTP handler for publishing messages to a topic.
//
// Design decision — raw bytes vs JSON wrapper:
// We accept a JSON body with a "payload" field (base64-encoded bytes) rather
// than raw bytes in the request body. Why?
//   - A JSON envelope lets us add metadata fields later (e.g., headers, key)
//     without changing the content type or breaking existing producers.
//   - base64 encoding the payload means producers can send arbitrary binary
//     data (images, protobuf) through a JSON API without escaping issues.
//   - Consumers receive payload as base64 too, so they can decode to the
//     original bytes regardless of encoding.
//
// Alternative: accept raw body bytes directly (simpler for text payloads).
// We go with the envelope approach because it's what production systems
// (Confluent REST Proxy, Google Pub/Sub) use, and it's more educational.

package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/GordenArcher/streamq/broker"
)

// PublishHandler handles POST /topics/{name}/publish.
type PublishHandler struct {
	broker *broker.Broker
}

// publishRequest is the expected JSON body for publishing a message.
type publishRequest struct {
	// Payload is the raw message content as a base64-encoded string.
	// json.Unmarshal automatically decodes base64 into []byte when the
	// target field is []byte, this is a Go stdlib convenience.
	Payload []byte `json:"payload"`
}

// publishResponse is returned after a successful publish.
type publishResponse struct {
	Offset    int64     `json:"offset"`
	Topic     string    `json:"topic"`
	Timestamp time.Time `json:"timestamp"`
}

// Publish handles POST /topics/{name}/publish.
// Accepts a message payload, appends it to the topic log, and fans it out
// to all active subscribers. Returns the assigned offset.
func (h *PublishHandler) Publish(w http.ResponseWriter, r *http.Request) {
	topicName := r.PathValue("name")

	// Verify the topic exists before decoding the body. Fail fast, no point
	// decoding a potentially large payload if the topic doesn't exist.
	if _, ok := h.broker.GetTopic(topicName); !ok {
		writeError(w, http.StatusNotFound, "topic not found")
		return
	}

	var req publishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	if len(req.Payload) == 0 {
		writeError(w, http.StatusBadRequest, "payload cannot be empty")
		return
	}

	offset, err := h.broker.Publish(topicName, req.Payload)
	if err != nil {
		// This can only happen if the topic was deleted between our existence
		// check above and the Publish call, a very narrow race condition.
		// Return 404 because from the caller's perspective the topic is gone.
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	writeSuccess(w, http.StatusAccepted, publishResponse{
		Offset:    offset,
		Topic:     topicName,
		Timestamp: time.Now().UTC(),
	}, "message published")
}

// Note on HTTP 202 Accepted vs 200 OK:
// We return 202 because "accepted" accurately describes what happened:
// the broker received and logged the message, but delivery to subscribers
// is asynchronous (it's happening in goroutines right now). The producer
// doesn't wait for delivery confirmation. This matches how real message
// brokers work and sets correct expectations for API consumers.
//
// If we wanted to wait for all subscribers to acknowledge delivery before
// responding, we'd return 200, but that would make publish latency
// proportional to the slowest subscriber, which defeats the purpose of
// async messaging.
