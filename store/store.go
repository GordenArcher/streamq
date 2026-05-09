// Defines the Store interface — the contract between the broker and whatever
// storage backend is active.
//
// Why an interface here?
// In v1 and v2, broker/topic.go held a *store.MemoryLog directly. That works
// fine until you want to swap in a different backend (WAL, BoltDB, Redis) —
// at which point you'd have to touch every file that references MemoryLog.
//
// By introducing a Store interface, the broker talks to an abstraction:
//
//   broker/topic.go  →  store.Store  ←  store.MemoryLog  (memory mode)
//                                    ←  store.WALStore    (wal mode)
//
// The broker doesn't know or care which backend is active. The decision is
// made once at startup in main.go based on STORAGE_MODE config, and the
// correct implementation is injected into every new Topic via NewTopic.
//
// Interface design principle, keep it minimal:
// Only expose what the broker actually needs. We don't put "CompactSegments"
// or "Flush" on the interface because those are WAL internals, callers
// shouldn't know or care about them. The interface is the broker's view of
// storage, not a complete description of storage capabilities.

package store

import "github.com/GordenArcher/streamq/types"

// Store is the interface that all streamq storage backends must implement.
// It models an append-only, offset-addressed message log.
//
// Implementations must be safe for concurrent use by multiple goroutines —
// the broker publishes and multiple delivery goroutines call Since()
// simultaneously.
type Store interface {
	// Append adds a message to the end of the log.
	// The implementation assigns the next sequential absolute offset to the
	// message and returns it. The caller must set msg.Offset to this value
	// before fanning out to subscribers.
	//
	// Implementations must be goroutine-safe.
	Append(msg types.Message) (offset int64, err error)

	// Since returns all messages with an absolute offset >= fromOffset,
	// in order. Used for replay when a subscriber connects or reconnects.
	//
	// Returns an error if fromOffset has been evicted (memory) or is
	// before the earliest retained segment (WAL).
	// Returns an empty slice (not an error) if the consumer is caught up.
	//
	// Implementations must be goroutine-safe.
	Since(fromOffset int64) ([]types.Message, error)

	// LatestOffset returns the absolute offset of the most recently appended
	// message, or -1 if the log is empty.
	// Used by the broker to compute consumer group lag.
	LatestOffset() int64

	// Len returns the number of messages currently accessible in the log.
	// For memory: messages in the retention window.
	// For WAL: messages across all retained segments.
	Len() int

	// Close flushes any buffered writes and releases resources (open file
	// handles, background goroutines). Called when a topic is deleted or
	// the broker shuts down.
	// For memory: a no-op.
	// For WAL: flushes the active segment's write buffer and closes files.
	Close() error
}
