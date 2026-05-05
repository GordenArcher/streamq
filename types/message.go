// Shared types used across multiple packages in streamq.
//
// Why a separate types package?
// Go does not allow import cycles. broker imports store (for MemoryLog), and
// store needs the Message type, so store cannot import broker. The solution
// is to lift the shared type into a neutral package that sits at the bottom
// of the dependency graph: both broker and store import types, but types
// imports nothing from this module. This is a standard Go pattern for
// breaking cycles caused by shared data structures.
//
// Dependency graph after this change:
//
//   main → api → broker → store → types
//                       ↗
//                 broker → types
//                delivery → broker

package types

import "time"

// Message is the atomic unit of data in streamq.
// It is intentionally encoding-agnostic, producers send raw bytes,
// consumers interpret them. The broker never inspects Payload bytes.
type Message struct {
	// ID is a unique identifier for this message, assigned at publish time.
	ID string `json:"id"`

	// Offset is the zero-based position of this message in the topic log.
	// Offsets are assigned by the store at append time and never change.
	// Consumers use offsets to request replay: "give me everything from N".
	Offset int64 `json:"offset"`

	// Topic is the name of the topic this message belongs to.
	Topic string `json:"topic"`

	// Payload is the raw message body as bytes. JSON-marshalled as base64.
	Payload []byte `json:"payload"`

	// Timestamp is when the broker received and logged this message.
	// Set server-side, consumers can trust it regardless of client clock skew.
	Timestamp time.Time `json:"timestamp"`
}
