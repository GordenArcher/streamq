// Message is the atomic unit of data in streamq.
//
// The concrete type now lives in the types package to break the import cycle:
//
//   broker/topic.go  imports store
//   store/memory.go  imports broker  ← cycle (was here)
//
// Moving Message to types means:
//   broker → types  (fine)
//   store  → types  (fine)
//   broker → store  (fine, no reverse dependency)
//
// We use a type alias (=) rather than a new type so that broker.Message and
// types.Message are identical — not just compatible. Code that does
// broker.Message{} or accepts a broker.Message parameter continues to work
// without any changes, and there are no implicit conversions needed anywhere.

package broker

import "github.com/GordenArcher/streamq/types"

// Message is the core event type. Type alias of types.Message.
// All broker-internal code can still write Message{...} as before.
type Message = types.Message
