// Server-Sent Events (SSE) delivery for streamq subscribers.
//
// What is SSE?
// SSE is a simple HTTP-based protocol for server-to-client streaming.
// The server holds the connection open and sends events as plain text:
//
//   data: {"offset":0,"payload":"aGVsbG8="}
//
//   data: {"offset":1,"payload":"d29ybGQ="}
//
// Each event ends with a blank line. The browser (or any SSE client)
// reassembles the stream and fires events in order.
//
// Why SSE over WebSocket for this use case?
// - SSE is unidirectional (server → client), which is exactly what a
//   message consumer needs. Consumers don't send data back to the broker
//   over the same connection.
// - SSE works over plain HTTP/1.1, no upgrade handshake, no framing
//   protocol. This means it works through HTTP proxies and load balancers
//   that don't support WebSocket upgrades.
// - SSE has built-in reconnect logic in browsers (Last-Event-ID header).
//   When a browser reconnects after a drop, it sends the last event ID it
//   received. We use this to resume from the right offset automatically.
// - The tradeoff: SSE is text-only and unidirectional. If consumers need
//   to send data back (acknowledgements, control messages), use WebSocket.
//
// In streamq we support both: use SSE for read-only consumers (dashboards,
// log tails, analytics), WebSocket for consumers that need bidirectional
// communication (future: explicit offset commits, flow control).
//
// v2 change: increments MessagesDeliveredTotal after every successful write
// so the /metrics endpoint shows per-topic, per-protocol delivery throughput.
// The protocol label is "sse".

package delivery

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/GordenArcher/streamq/broker"
	"github.com/GordenArcher/streamq/metrics"
)

const sseProtocol = "sse"

// SSEEvent is what we write per message over the SSE stream.
// Keeping it flat (not wrapping in another envelope) reduces bytes on the wire
// and is easier for clients to parse.
type SSEEvent struct {
	ID        string    `json:"id"`
	Offset    int64     `json:"offset"`
	Topic     string    `json:"topic"`
	Payload   []byte    `json:"payload"` // base64 when marshalled to JSON
	Timestamp time.Time `json:"timestamp"`
}

// ServeSSE handles the long-lived SSE connection for a subscriber.
//
// Flow:
//  1. Set SSE-required headers.
//  2. Check Last-Event-ID for browser reconnect offset hint.
//  3. Subscribe to the topic (with optional replay).
//  4. Loop: read from subscriber channel → write SSE event → flush.
//  5. On client disconnect (r.Context().Done()), unsubscribe and return.
//
// Parameters:
//   - w, r: standard HTTP handler args
//   - b: the broker (used to subscribe/unsubscribe and commit offsets)
//   - topicName, subscriberID, groupID: routing metadata
//   - fromOffset: starting offset (-1 for tail, >=0 for replay)
func ServeSSE(
	w http.ResponseWriter,
	r *http.Request,
	b *broker.Broker,
	m *metrics.Metrics,
	topicName, subscriberID, groupID string,
	fromOffset int64,
) {
	// SSE requires specific headers. Without these, the browser won't
	// recognise the response as an event stream.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	// Keep-Alive is important: without it, some proxies (nginx default config)
	// will buffer the response until the connection closes, defeating streaming.
	w.Header().Set("Connection", "keep-alive")
	// Allow browser clients from any origin. In production, restrict this
	// to your frontend domain.
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Check if the browser is reconnecting with a Last-Event-ID.
	// This is the SSE reconnect protocol: the browser automatically sends
	// the ID of the last event it received, so we can resume from there.
	// Only override fromOffset if no explicit offset was requested.
	if fromOffset < 0 {
		if lastID := r.Header.Get("Last-Event-ID"); lastID != "" {
			if offset, err := strconv.ParseInt(lastID, 10, 64); err == nil {
				// Resume from the message after the last one received.
				fromOffset = offset + 1
			}
		}
	}

	// Assert that ResponseWriter supports flushing.
	// net/http's default ResponseWriter implements http.Flusher, but it's
	// not guaranteed by the interface. We check at runtime to fail clearly.
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	// Subscribe to the topic. This returns a Subscriber with a channel we read from.
	sub, err := b.Subscribe(topicName, subscriberID, groupID, sseProtocol, fromOffset)
	if err != nil {
		http.Error(w, fmt.Sprintf("subscribe failed: %v", err), http.StatusBadRequest)
		return
	}

	// Ensure we always unsubscribe when this handler returns, regardless of
	// how we exit (client disconnect, server shutdown, panic recovery).
	defer b.Unsubscribe(topicName, subscriberID)

	// Send a comment event as a keepalive to confirm the connection is live.
	// SSE comments start with ":". They're ignored by event parsers but
	// prevent proxies from closing idle connections.
	fmt.Fprintf(w, ": connected to topic %s\n\n", topicName)
	flusher.Flush()

	// Main delivery loop.
	// We select on two channels:
	//   - sub.Ch: new messages from the broker
	//   - r.Context().Done(): client disconnected (browser closed tab, network drop)
	//
	// Why select instead of just ranging over sub.Ch?
	// range over a channel blocks until the channel is closed. If we only
	// ranged on sub.Ch, we'd never notice the client disconnecting until the
	// broker tries to send a message. Using select lets us react to disconnect
	// immediately, freeing the goroutine and channel buffer.
	for {
		select {
		case msg, open := <-sub.Ch:
			if !open {
				// Channel was closed by the broker (topic deleted or server shutdown).
				// Send a final comment event so clients know to stop reconnecting.
				fmt.Fprintf(w, ": topic closed\n\n")
				flusher.Flush()
				return
			}

			// Marshal the message to JSON for the event data field.
			event := SSEEvent{
				ID:        fmt.Sprintf("%d", msg.Offset),
				Offset:    msg.Offset,
				Topic:     msg.Topic,
				Payload:   msg.Payload,
				Timestamp: msg.Timestamp,
			}

			data, err := json.Marshal(event)
			if err != nil {
				// This should never happen with our simple struct, but log and skip.
				fmt.Printf("sse: failed to marshal message at offset %d: %v\n", msg.Offset, err)
				continue
			}

			// SSE event format:
			//   id: <event-id>       ← used by browser for Last-Event-ID on reconnect
			//   data: <json>         ← the payload
			//   <blank line>         ← signals end of event
			fmt.Fprintf(w, "id: %d\ndata: %s\n\n", msg.Offset, data)
			flusher.Flush()

			// Record the delivery, happens after the write succeeds.
			// If the write failed (client disconnected mid-write), we'd have
			// returned already, so this count is accurate.
			if m != nil {
				m.MessagesDeliveredTotal.WithLabelValues(topicName, sseProtocol).Inc()
			}

			// Commit the offset for consumer group tracking.
			// In v1 we commit immediately after sending (at-most-once delivery
			// guarantee). For at-least-once, commit only after the client
			// sends an explicit acknowledgement, a future extension.
			b.CommitOffset(topicName, groupID, msg.Offset)

		case <-r.Context().Done():
			// Client disconnected. Clean exit, the deferred Unsubscribe handles cleanup.
			return
		}
	}
}
