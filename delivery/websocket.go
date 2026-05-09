// WebSocket delivery handler with explicit ack support.
//
// v3 change: the read pump now parses incoming client frames. When a client
// sends {"ack": <offset>}, CommitOffset is called for that specific offset.
// This upgrades the delivery guarantee from at-most-once to at-least-once:
//
//   at-most-once  (v1/v2): commit on send, if consumer crashes after
//                           receiving but before processing, message is lost.
//
//   at-least-once (v3 WS): commit only on ack, if consumer crashes after
//                           receiving but before acking, the broker will
//                           redeliver from the last committed offset on
//                           reconnect. Consumer must handle duplicates.
//
// SSE remains at-most-once (auto-commit on send) because SSE is
// unidirectional, the client has no channel to send acks back.
// For at-least-once SSE, the client would need to call a separate
// HTTP endpoint to commit, a future extension.
//
// Ack frame format (client → server):
//   {"ack": 42}
//
// The broker only advances the committed offset when this frame arrives.
// Until then, lag grows and the group will redeliver from the last committed
// offset on reconnect.
//
// Why WebSocket in addition to SSE?
// WebSocket is a full-duplex protocol: both client and server can send
// messages at any time. This matters for:
//   - Explicit acknowledgements: client sends "ack: offset 42" after processing
//   - Flow control: client sends "pause" / "resume" to throttle delivery
//   - Future: client-side publish (send a message through an existing WS conn)
//
// Goroutine model:
// Each WebSocket connection runs two goroutines:
//   - The "write pump": reads from sub.Ch and writes to the WebSocket.
//   - The "read pump": reads from the WebSocket (handles acks and ping/pong).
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

const wsProtocol = "ws"

var wsUpgrader = websocket.Upgrader{
	// Buffer sizes control how much data is buffered before being sent to
	// the OS network stack. 1024 bytes is fine for typical JSON messages.
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	// DEVELOPMENT ONLY: allow all origins.
	// Replace with origin validation before deploying.
	CheckOrigin: func(r *http.Request) bool { return true },
}

// WSMessage is the JSON structure written to the WebSocket per event.
// Mirrors SSEEvent for consistency, clients can use the same parsing code
// regardless of which protocol they chose.
type WSMessage struct {
	ID        string    `json:"id"`
	Offset    int64     `json:"offset"`
	Topic     string    `json:"topic"`
	Payload   []byte    `json:"payload"`
	Timestamp time.Time `json:"timestamp"`
}

// ackFrame is the structure of an acknowledgement sent by the client.
// The client sends {"ack": <offset>} after successfully processing a message.
type ackFrame struct {
	Ack int64 `json:"ack"`
}

// ServeWebSocket handles the WebSocket upgrade and message delivery loop.
//
// Two-goroutine model:
//   - Write pump: reads from sub.Ch, writes to WebSocket.
//   - Read pump: reads from WebSocket (handles acks and ping/pong events).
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

	// Reads messages from sub.Ch and writes them to the WebSocket.
	// Only this goroutine calls conn.WriteMessage — gorilla requires it.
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

				// Record delivery metric after successful write.
				if m != nil {
					m.MessagesDeliveredTotal.WithLabelValues(topicName, wsProtocol).Inc()
				}

				// NOTE: we do NOT commit the offset here (unlike v2).
				// The offset is committed only when the client sends {"ack": N}.
				// This is the at-least-once guarantee: if the client crashes
				// after receiving but before acking, the broker redelivers
				// from the last committed offset on reconnect.
				//
				// Exception: ungrouped subscribers (groupID == "") have no
				// meaningful offset to track, so we auto-commit for them.
				if groupID == "" {
					b.CommitOffset(topicName, groupID, msg.Offset)
				}
			}
		}
	}()

	// Read pump with ping/pong keepalive
	// Reads client frames. Two types are handled:
	//   1. Control frames (ping/pong/close) — handled automatically by gorilla.
	//   2. Ack frames: {"ack": <offset>} — commits the group offset.
	//
	// Any other message type is silently ignored, the broker doesn't need
	// clients to send anything else in v3.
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

	// Block and read messages from the client.
	// In v3, we parse acks from these messages.
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			// Client disconnected or connection error — exit cleanly.
			break
		}

		// Try to parse as an ack frame.
		var frame ackFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			// Not valid JSON or not an ack — ignore silently.
			continue
		}

		// frame.Ack == 0 is ambiguous (could be offset 0 or an empty struct),
		// but offset 0 is a valid ack. We commit it either way.
		if groupID != "" {
			b.CommitOffset(topicName, groupID, frame.Ack)
		}
	}
}
