// WebSocket delivery for streamq subscribers.
//
// Why WebSocket in addition to SSE?
// WebSocket is a full-duplex protocol: both client and server can send
// messages at any time. This matters for:
//   - Explicit acknowledgements: client sends "ack: offset 42" after processing
//   - Flow control: client sends "pause" / "resume" to throttle delivery
//   - Future: client-side publish (send a message through an existing WS conn)
//
// In our v1 we don't implement acks or flow control, the WebSocket handler
// is structurally similar to SSE. But the protocol choice leaves the door
// open. If you used SSE everywhere, adding bidirectional features would
// require replacing the protocol entirely.
//
// WebSocket upgrade:
// A WebSocket connection starts as an HTTP GET request. The server responds
// with 101 Switching Protocols, and from that point the TCP connection is
// used as a WebSocket. We use gorilla/websocket for the upgrade and framing
// because the stdlib doesn't include a WebSocket implementation.
//
// Goroutine model:
// Each WebSocket connection runs two goroutines:
//   - The "write pump": reads from sub.Ch and writes to the WebSocket.
//   - The "read pump": reads from the WebSocket (currently just discards
//     messages, but this is where you'd handle acks in the future).
//
// Why two goroutines?
// gorilla/websocket is not safe for concurrent reads and concurrent writes.
// The standard pattern is exactly this: one goroutine owns all writes, one
// owns all reads. They coordinate via a done channel.

package delivery

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/GordenArcher/streamq/broker"
	"github.com/GordenArcher/streamq/metrics"
	"github.com/gorilla/websocket"
)

// wsUpgrader configures the WebSocket upgrade.
// CheckOrigin is set to always return true for development, in production,
// validate r.Header.Get("Origin") against an allowlist.
var wsUpgrader = websocket.Upgrader{
	// Buffer sizes control how much data is buffered before being sent to
	// the OS network stack. 1024 bytes is fine for typical JSON messages.
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,

	// DEVELOPMENT ONLY: allow all origins.
	// Replace with origin validation before deploying.
	CheckOrigin: func(r *http.Request) bool { return true },
}

const wsProtocol = "ws"

// WSMessage is the JSON structure written to the WebSocket for each event.
// Mirrors SSEEvent for consistency, clients can use the same parsing code
// regardless of which protocol they chose.
type WSMessage struct {
	ID        string    `json:"id"`
	Offset    int64     `json:"offset"`
	Topic     string    `json:"topic"`
	Payload   []byte    `json:"payload"`
	Timestamp time.Time `json:"timestamp"`
}

// ServeWebSocket handles the WebSocket upgrade and message delivery loop.
//
// Two-goroutine model:
//   - Write pump: reads from sub.Ch, writes to WebSocket.
//   - Read pump: reads from WebSocket (handles ping/pong; discards client msgs in v1).
//
// gorilla/websocket requires exactly one concurrent reader and one concurrent
// writer, this model satisfies that constraint.
func ServeWebSocket(
	w http.ResponseWriter,
	r *http.Request,
	b *broker.Broker,
	m *metrics.Metrics,
	topicName, subscriberID, groupID string,
	fromOffset int64,
) {
	// Upgrade the HTTP connection to WebSocket.
	// After this call, w and r are no longer usable, all communication
	// happens through the conn object.
	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrade writes its own error response, so we just log and return.
		fmt.Printf("ws: upgrade failed for subscriber %s: %v\n", subscriberID, err)
		return
	}
	defer conn.Close()

	// Subscribe to the topic.
	sub, err := b.Subscribe(topicName, subscriberID, groupID, wsProtocol, fromOffset)
	if err != nil {
		// Can't use http.Error after upgrade. Send a WebSocket close frame.
		conn.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseInternalServerErr, err.Error()),
		)
		return
	}
	defer b.Unsubscribe(topicName, subscriberID)

	// done is closed when either pump exits, signalling the other to stop.
	// This ensures both goroutines clean up even if only one detects the
	// disconnect.
	done := make(chan struct{})

	// Write pump: reads messages from sub.Ch and writes to the WebSocket.
	// Runs in a separate goroutine so the read pump can run concurrently.
	go func() {
		defer close(done)

		for {
			select {
			case msg, open := <-sub.Ch:
				if !open {
					// Channel closed by broker, topic deleted or server shutdown.
					conn.WriteMessage(
						websocket.CloseMessage,
						websocket.FormatCloseMessage(websocket.CloseNormalClosure, "topic closed"),
					)
					return
				}

				wsMsg := WSMessage{
					ID:        fmt.Sprintf("%d", msg.Offset),
					Offset:    msg.Offset,
					Topic:     msg.Topic,
					Payload:   msg.Payload,
					Timestamp: msg.Timestamp,
				}

				data, err := json.Marshal(wsMsg)
				if err != nil {
					fmt.Printf("ws: marshal error at offset %d: %v\n", msg.Offset, err)
					continue
				}

				// WriteMessage is not goroutine-safe, only the write pump
				// calls it, so this is safe.
				if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
					// Client disconnected mid-write. Exit the pump.
					return
				}

				// Record delivery after the write succeeds.
				if m != nil {
					m.MessagesDeliveredTotal.WithLabelValues(topicName, wsProtocol).Inc()
				}

				// Commit offset for consumer group tracking.
				b.CommitOffset(topicName, groupID, msg.Offset)
			}
		}
	}()

	// Read pump: reads from the WebSocket and handles control frames.
	// gorilla/websocket requires that you read from the connection to
	// process ping/pong/close frames, even if you don't care about client
	// messages. Without this, the connection will not respond to pings and
	// the browser will eventually close it.
	//
	// Set a read deadline: if no message is received within the ping interval,
	// the connection is considered dead.
	const (
		pongWait   = 60 * time.Second
		pingPeriod = (pongWait * 9) / 10 // slightly less than pongWait
	)

	conn.SetReadDeadline(time.Now().Add(pongWait))

	// Reset the deadline every time a pong is received.
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// Ping ticker: sends a ping every pingPeriod to keep the connection alive
	// and detect dead connections before they time out at the OS level.
	pingTicker := time.NewTicker(pingPeriod)
	defer pingTicker.Stop()

	go func() {
		for {
			select {
			case <-pingTicker.C:
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			case <-done:
				return
			}
		}
	}()

	// Block until the client disconnects or sends a message.
	// We discard all client messages in v1. In a future version, parse
	// them here to handle explicit acks or control commands.
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			// Normal disconnect or error, the write pump will detect this
			// and close done, triggering cleanup.
			break
		}
	}
}
