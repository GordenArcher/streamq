// Unit tests for MemoryLog.
//
// Testing philosophy used here:
// Each test targets one behaviour, not one function. A function like Append
// has several distinct behaviours (assigns offsets sequentially, evicts when
// full, is safe under concurrency), each gets its own test so failures are
// pinpointed immediately without reading the whole test body.
//
// We also test the failure paths explicitly (evicted offset, empty log) because
// those are the paths that cause hard-to-debug bugs in production if they
// silently return wrong data instead of clear errors.

package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/GordenArcher/streamq/types"
)

// makeMsg builds a minimal types.Message for test use.
// We don't fill Offset or Timestamp because those are set by the log itself.
func makeMsg(topic, payload string) types.Message {
	return types.Message{
		ID:        fmt.Sprintf("test-%s", payload),
		Topic:     topic,
		Payload:   []byte(payload),
		Timestamp: time.Now(),
	}
}

// TestAppend_AssignsSequentialOffsets verifies that each appended message
// gets the next offset in sequence starting from 0.
func TestAppend_AssignsSequentialOffsets(t *testing.T) {
	log := NewMemoryLog(10)

	for i := 0; i < 5; i++ {
		offset, err := log.Append(makeMsg("topic", fmt.Sprintf("msg%d", i)))
		if err != nil {
			t.Fatalf("Append(%d) unexpected error: %v", i, err)
		}
		if offset != int64(i) {
			t.Errorf("Append(%d) offset = %d, want %d", i, offset, i)
		}
	}
}

// TestAppend_EvictsOldestWhenFull verifies that once the log reaches
// maxRetention, appending a new message drops the oldest one and the
// baseOffset advances so absolute offsets remain correct.
func TestAppend_EvictsOldestWhenFull(t *testing.T) {
	const maxRetention = 3
	log := NewMemoryLog(maxRetention)

	// Fill the log to capacity (offsets 0, 1, 2).
	for i := 0; i < maxRetention; i++ {
		log.Append(makeMsg("t", fmt.Sprintf("m%d", i)))
	}

	// Append a fourth message, should evict offset 0 and assign offset 3.
	offset, err := log.Append(makeMsg("t", "m3"))
	if err != nil {
		t.Fatalf("Append after full: unexpected error: %v", err)
	}
	if offset != int64(maxRetention) {
		t.Errorf("offset after eviction = %d, want %d", offset, maxRetention)
	}

	// The log still has exactly maxRetention messages.
	if log.Len() != maxRetention {
		t.Errorf("Len after eviction = %d, want %d", log.Len(), maxRetention)
	}

	// Offset 0 should now be evicted, Since(0) must return an error.
	_, err = log.Since(0)
	if err == nil {
		t.Error("Since(0) after eviction: expected error, got nil")
	}
}

// TestAppend_OffsetRemainsGloballyCorrectAfterEviction checks that a message
// appended after multiple evictions still has the correct absolute offset.
// This is the "baseOffset accounting" test, the trickiest part of the store.
func TestAppend_OffsetRemainsGloballyCorrectAfterEviction(t *testing.T) {
	const maxRetention = 5
	log := NewMemoryLog(maxRetention)

	// Append 12 messages, this causes 7 evictions (12 - 5 = 7).
	const total = 12
	var lastOffset int64
	for i := 0; i < total; i++ {
		o, _ := log.Append(makeMsg("t", fmt.Sprintf("m%d", i)))
		lastOffset = o
	}

	// Last offset should be total-1 = 11, not some post-eviction relative index.
	if lastOffset != total-1 {
		t.Errorf("lastOffset = %d, want %d", lastOffset, total-1)
	}

	// The in-memory log should still only hold maxRetention messages.
	if log.Len() != maxRetention {
		t.Errorf("Len = %d, want %d", log.Len(), maxRetention)
	}
}

// TestSince_ReturnsMessagesFromOffset verifies that Since returns only
// messages at or after the given offset, in order.
func TestSince_ReturnsMessagesFromOffset(t *testing.T) {
	log := NewMemoryLog(10)

	for i := 0; i < 5; i++ {
		log.Append(makeMsg("t", fmt.Sprintf("m%d", i)))
	}

	// Request from offset 2, should return messages at offsets 2, 3, 4.
	msgs, err := log.Since(2)
	if err != nil {
		t.Fatalf("Since(2) unexpected error: %v", err)
	}
	if len(msgs) != 3 {
		t.Fatalf("Since(2) len = %d, want 3", len(msgs))
	}
	for i, msg := range msgs {
		want := int64(i + 2)
		if msg.Offset != want {
			t.Errorf("msgs[%d].Offset = %d, want %d", i, msg.Offset, want)
		}
	}
}

// TestSince_ReturnsEmptyForTailOffset verifies that asking for an offset
// beyond the latest message returns an empty slice (not an error), the
// consumer is already caught up.
func TestSince_ReturnsEmptyForTailOffset(t *testing.T) {
	log := NewMemoryLog(10)
	log.Append(makeMsg("t", "only"))

	msgs, err := log.Since(99)
	if err != nil {
		t.Fatalf("Since(99) unexpected error: %v", err)
	}
	if len(msgs) != 0 {
		t.Errorf("Since(99) len = %d, want 0", len(msgs))
	}
}

// TestSince_ErrorForEvictedOffset verifies that requesting an offset that
// has been evicted returns a clear error, not wrong data.
func TestSince_ErrorForEvictedOffset(t *testing.T) {
	log := NewMemoryLog(2)

	// Append 3 messages — offset 0 gets evicted.
	log.Append(makeMsg("t", "a"))
	log.Append(makeMsg("t", "b"))
	log.Append(makeMsg("t", "c"))

	_, err := log.Since(0)
	if err == nil {
		t.Error("Since(0) on evicted offset: expected error, got nil")
	}
}

// TestSince_ReturnsFromFirstRetainedOffsetAfterEviction checks that after
// evictions, Since(baseOffset) returns the full retained window correctly.
func TestSince_ReturnsFromFirstRetainedOffsetAfterEviction(t *testing.T) {
	const maxRetention = 3
	log := NewMemoryLog(maxRetention)

	// Append 5 messages, offsets 0..4. After evictions, log holds 2,3,4.
	for i := 0; i < 5; i++ {
		log.Append(makeMsg("t", fmt.Sprintf("m%d", i)))
	}

	// Since(2) should succeed and return all 3 retained messages.
	msgs, err := log.Since(2)
	if err != nil {
		t.Fatalf("Since(2) unexpected error: %v", err)
	}
	if len(msgs) != maxRetention {
		t.Errorf("Since(2) len = %d, want %d", len(msgs), maxRetention)
	}
	if msgs[0].Offset != 2 {
		t.Errorf("msgs[0].Offset = %d, want 2", msgs[0].Offset)
	}
}

// TestLatestOffset_NegativeOneWhenEmpty verifies the sentinel value for
// an empty log, which subscribers use to detect "start from tail".
func TestLatestOffset_NegativeOneWhenEmpty(t *testing.T) {
	log := NewMemoryLog(10)
	if lo := log.LatestOffset(); lo != -1 {
		t.Errorf("LatestOffset on empty log = %d, want -1", lo)
	}
}

func TestLatestOffset_ReturnsLastAppendedOffset(t *testing.T) {
	log := NewMemoryLog(10)
	log.Append(makeMsg("t", "a"))
	log.Append(makeMsg("t", "b"))
	log.Append(makeMsg("t", "c"))

	if lo := log.LatestOffset(); lo != 2 {
		t.Errorf("LatestOffset = %d, want 2", lo)
	}
}

// TestAppend_ConcurrentWritesSafe verifies there are no data races when
// multiple goroutines append simultaneously. Run with -race to catch issues.
//
// This is the most important test for the store: a single data race here
// would cause silent corruption in a real broker under load.
func TestAppend_ConcurrentWritesSafe(t *testing.T) {
	const (
		goroutines   = 20
		messagesEach = 50
		maxRetention = 100
	)

	log := NewMemoryLog(maxRetention)

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		g := g // capture loop variable
		go func() {
			defer wg.Done()
			for m := 0; m < messagesEach; m++ {
				_, err := log.Append(makeMsg("t", fmt.Sprintf("g%d-m%d", g, m)))
				if err != nil {
					t.Errorf("concurrent Append error: %v", err)
				}
			}
		}()
	}

	wg.Wait()

	// The log should hold exactly maxRetention messages (total writes = 1000,
	// far exceeding retention).
	if log.Len() != maxRetention {
		t.Errorf("Len after concurrent writes = %d, want %d", log.Len(), maxRetention)
	}
}

// TestSince_ConcurrentReadsSafe verifies that concurrent readers don't race
// with each other or with a concurrent writer.
func TestSince_ConcurrentReadsSafe(t *testing.T) {
	log := NewMemoryLog(50)

	// Pre-fill
	for i := 0; i < 20; i++ {
		log.Append(makeMsg("t", fmt.Sprintf("m%d", i)))
	}

	var wg sync.WaitGroup
	const readers = 30

	wg.Add(readers + 1) // readers + 1 concurrent writer

	// Concurrent writer
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			log.Append(makeMsg("t", fmt.Sprintf("late-%d", i)))
		}
	}()

	// Concurrent readers
	for r := 0; r < readers; r++ {
		go func() {
			defer wg.Done()
			// Since may return an error if offset 0 was evicted by the writer —
			// that's correct behaviour, not a test failure.
			log.Since(0)
			log.LatestOffset()
			log.Len()
		}()
	}

	wg.Wait()
}
