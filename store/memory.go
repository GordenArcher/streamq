// Implements an in-memory, append-only message log for a single topic.
//
// Why a separate store package instead of putting this in broker/topic.go?
// Separating storage from broker logic follows the same reasoning as
// service-layer architecture in Django: the broker orchestrates behaviour,
// the store owns persistence. When you eventually add disk-backed storage
// (WAL files, BoltDB, etc.), you swap out the store without touching broker
// logic. The broker talks to a Store interface, not a concrete type.
//
// Why append-only?
// Real Kafka topics are immutable logs — you only ever append. This makes
// offset-based replay trivial: message at offset N is always log[N]. If you
// allowed deletion or mutation, offsets would become unreliable and you'd
// need a more complex indexing scheme.
//
// Ring-buffer eviction:
// Pure append-only growth is fine for short-lived demos but will OOM a real
// server. We implement a soft cap (MaxRetention): once the log exceeds that
// size, we evict the oldest messages. The key insight is that we keep a
// baseOffset counter so that even after eviction, message offsets remain
// globally correct — a message at absolute offset 1500 is still offset 1500
// even if the in-memory log only holds offsets 1000–1999.

package store

import (
	"fmt"
	"sync"

	"github.com/GordenArcher/streamq/types"
)

// MemoryLog is a thread-safe, append-only message log backed by a Go slice.
//
// Concurrency model:
// We use a single sync.RWMutex. Appends (writes) take a full write lock.
// Reads (Since, Len) take a read lock so multiple consumers can read
// concurrently without blocking each other. This is fine because reads vastly
// outnumber writes in a typical pub/sub workload.
type MemoryLog struct {
	mu           sync.RWMutex
	messages     []types.Message
	baseOffset   int64 // absolute offset of messages[0] after eviction
	maxRetention int   // max messages to keep in memory at once
}

// NewMemoryLog creates an empty log with the given retention cap.
// maxRetention must be > 0; the caller (broker) is responsible for
// validating this before construction.
func NewMemoryLog(maxRetention int) *MemoryLog {
	return &MemoryLog{
		// Pre-allocate the slice to maxRetention capacity to avoid repeated
		// heap allocations as the log fills up. This is a Go performance
		// idiom: if you know the upper bound, hint it to the runtime.
		messages:     make([]types.Message, 0, maxRetention),
		maxRetention: maxRetention,
		baseOffset:   0,
	}
}

// Append adds a message to the end of the log.
// It assigns the next sequential absolute offset to the message and returns
// the assigned offset so the broker can set it on the Message struct before
// fanning out to subscribers.
//
// If the log has reached maxRetention, the oldest message is evicted first
// (ring-buffer behaviour). baseOffset is incremented to keep absolute offsets
// consistent.
func (l *MemoryLog) Append(msg types.Message) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Calculate what the next absolute offset will be.
	// It's baseOffset + current length (number of messages in log).
	nextOffset := l.baseOffset + int64(len(l.messages))
	msg.Offset = nextOffset

	// Evict the oldest message if we've hit the retention cap.
	// We re-slice from index 1, which drops messages[0] and shifts everything
	// left. baseOffset is incremented so callers asking for "offset 0" after
	// eviction get a clear "offset too old" error rather than wrong data.
	if len(l.messages) >= l.maxRetention {
		l.messages = l.messages[1:]
		l.baseOffset++
	}

	l.messages = append(l.messages, msg)
	return nextOffset, nil
}

// Since returns all messages with an absolute offset >= fromOffset.
//
// This is the replay mechanism: a reconnecting consumer passes its last known
// offset + 1 and gets everything it missed. A brand-new consumer passes 0 to
// get the full retained history.
//
// Returns an error if fromOffset has already been evicted (too old).
// Returns an empty slice (not an error) if fromOffset is beyond the latest
// message, the consumer is caught up.
func (l *MemoryLog) Since(fromOffset int64) ([]types.Message, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Requested offset is older than our earliest retained message.
	if fromOffset < l.baseOffset {
		return nil, fmt.Errorf(
			"store: offset %d has been evicted; earliest available offset is %d",
			fromOffset, l.baseOffset,
		)
	}

	// Translate absolute offset to slice index.
	// Example: baseOffset=500, fromOffset=503 → sliceIndex=3
	sliceIndex := int(fromOffset - l.baseOffset)

	// Consumer is already at the head, nothing to replay.
	if sliceIndex >= len(l.messages) {
		return []types.Message{}, nil
	}

	// Return a copy of the slice, not the slice itself.
	// If we returned l.messages[sliceIndex:] directly, the caller would hold
	// a reference into our internal array, which could cause data races if
	// Append evicts and re-slices while the caller is iterating.
	result := make([]types.Message, len(l.messages)-sliceIndex)
	copy(result, l.messages[sliceIndex:])
	return result, nil
}

// Len returns the number of messages currently in the log.
// Used by the broker to report topic stats via the API.
func (l *MemoryLog) Len() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.messages)
}

// LatestOffset returns the absolute offset of the most recently appended
// message, or -1 if the log is empty.
// Consumers use this to subscribe from "now" (tail) without replaying history.
func (l *MemoryLog) LatestOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.messages) == 0 {
		return -1
	}
	return l.messages[len(l.messages)-1].Offset
}

// Close is a no-op for MemoryLog, there are no file handles or background
// goroutines to clean up. Exists to satisfy the Store interface so MemoryLog
// and WALStore are interchangeable.
func (l *MemoryLog) Close() error {
	return nil
}

// compile-time assertion: MemoryLog must implement Store.
// If the interface changes and MemoryLog falls out of sync, this line
// produces a clear compile error pointing here rather than a confusing
// "does not implement" error deep in broker code.
var _ Store = (*MemoryLog)(nil)
