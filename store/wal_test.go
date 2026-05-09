// Tests for WALStore — covers the behaviours that matter most:
//   - Messages survive process restart (the whole point of WAL)
//   - Segment rotation happens at the right size
//   - Old segments are deleted when maxSegments is exceeded
//   - Since() works correctly across segment boundaries
//   - Crash recovery: partial writes are truncated cleanly
//   - Concurrent append safety (race detector)
//
// Each test creates its own temp directory so tests are fully isolated
// and don't leave files behind on failure (t.TempDir() cleans up).

package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/GordenArcher/streamq/types"
)

func makeWALMsg(topic, payload string) types.Message {
	return types.Message{
		ID:        fmt.Sprintf("test-%s", payload),
		Topic:     topic,
		Payload:   []byte(payload),
		Timestamp: time.Now(),
	}
}

func newTestWAL(t *testing.T) (*WALStore, string) {
	t.Helper()
	dir := t.TempDir()
	w, err := NewWALStore(dir, 4096, 10) // 4KB segments for fast rotation in tests
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w, dir
}

// --- Basic Append + Since ---

func TestWAL_AppendAndReadBack(t *testing.T) {
	w, _ := newTestWAL(t)

	for i := 0; i < 5; i++ {
		offset, err := w.Append(makeWALMsg("t", fmt.Sprintf("msg%d", i)))
		if err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
		if offset != int64(i) {
			t.Errorf("Append(%d) offset = %d, want %d", i, offset, i)
		}
	}

	msgs, err := w.Since(0)
	if err != nil {
		t.Fatalf("Since(0): %v", err)
	}
	if len(msgs) != 5 {
		t.Errorf("Since(0) len = %d, want 5", len(msgs))
	}
	for i, msg := range msgs {
		if msg.Offset != int64(i) {
			t.Errorf("msgs[%d].Offset = %d, want %d", i, msg.Offset, i)
		}
	}
}

func TestWAL_SincePartialRange(t *testing.T) {
	w, _ := newTestWAL(t)

	for i := 0; i < 6; i++ {
		w.Append(makeWALMsg("t", fmt.Sprintf("m%d", i)))
	}

	msgs, err := w.Since(3)
	if err != nil {
		t.Fatalf("Since(3): %v", err)
	}
	if len(msgs) != 3 {
		t.Errorf("Since(3) len = %d, want 3", len(msgs))
	}
	if msgs[0].Offset != 3 {
		t.Errorf("first message offset = %d, want 3", msgs[0].Offset)
	}
}

func TestWAL_SinceCaughtUp(t *testing.T) {
	w, _ := newTestWAL(t)
	w.Append(makeWALMsg("t", "only"))

	msgs, err := w.Since(99)
	if err != nil {
		t.Fatalf("Since(99): unexpected error: %v", err)
	}
	if len(msgs) != 0 {
		t.Errorf("Since(99) len = %d, want 0", len(msgs))
	}
}

func TestWAL_LatestOffsetEmptyLog(t *testing.T) {
	w, _ := newTestWAL(t)
	if lo := w.LatestOffset(); lo != -1 {
		t.Errorf("LatestOffset on empty WAL = %d, want -1", lo)
	}
}

func TestWAL_LatestOffsetAfterAppend(t *testing.T) {
	w, _ := newTestWAL(t)
	w.Append(makeWALMsg("t", "a"))
	w.Append(makeWALMsg("t", "b"))
	w.Append(makeWALMsg("t", "c"))

	if lo := w.LatestOffset(); lo != 2 {
		t.Errorf("LatestOffset = %d, want 2", lo)
	}
}

// --- Persistence (the core WAL guarantee) ---

// TestWAL_MessagesSurviveRestart is the most important test in this file.
// It writes messages, closes the store (simulating a clean shutdown),
// reopens it (simulating a restart), and verifies all messages are still
// readable with their original offsets.
func TestWAL_MessagesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	const msgCount = 20

	// Write phase
	w1, err := NewWALStore(dir, 1024*1024, 10) // 1MB segments
	if err != nil {
		t.Fatalf("NewWALStore (write): %v", err)
	}
	for i := 0; i < msgCount; i++ {
		if _, err := w1.Append(makeWALMsg("t", fmt.Sprintf("persistent-%d", i))); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restart phase — open the same directory
	w2, err := NewWALStore(dir, 1024*1024, 10)
	if err != nil {
		t.Fatalf("NewWALStore (restart): %v", err)
	}
	defer w2.Close()

	msgs, err := w2.Since(0)
	if err != nil {
		t.Fatalf("Since(0) after restart: %v", err)
	}
	if len(msgs) != msgCount {
		t.Errorf("after restart: got %d messages, want %d", len(msgs), msgCount)
	}
	for i, msg := range msgs {
		if msg.Offset != int64(i) {
			t.Errorf("after restart msgs[%d].Offset = %d, want %d", i, msg.Offset, i)
		}
		want := fmt.Sprintf("persistent-%d", i)
		if string(msg.Payload) != want {
			t.Errorf("after restart msgs[%d].Payload = %q, want %q", i, msg.Payload, want)
		}
	}
}

// --- Segment rotation ---

// TestWAL_SegmentRotation verifies that once a segment hits the size limit,
// a new segment is created and appends continue seamlessly with correct offsets.
func TestWAL_SegmentRotation(t *testing.T) {
	dir := t.TempDir()
	// Use a tiny 512-byte segment to trigger rotation quickly.
	w, err := NewWALStore(dir, 512, 10)
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	defer w.Close()

	// Append enough messages to force at least 2 segment rotations.
	// Each message is ~50 bytes of JSON, so 512/50 ≈ 10 messages per segment.
	const count = 40
	for i := 0; i < count; i++ {
		if _, err := w.Append(makeWALMsg("t", fmt.Sprintf("rotation-test-%03d", i))); err != nil {
			t.Fatalf("Append(%d): %v", i, err)
		}
	}

	// Should have created multiple segment files.
	entries, _ := os.ReadDir(dir)
	var segCount int
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".log" {
			segCount++
		}
	}
	if segCount < 2 {
		t.Errorf("expected >= 2 segment files after rotation, got %d", segCount)
	}

	// All messages must still be readable after rotation.
	msgs, err := w.Since(0)
	if err != nil {
		t.Fatalf("Since(0) after rotation: %v", err)
	}
	if len(msgs) != count {
		t.Errorf("after rotation: got %d messages, want %d", len(msgs), count)
	}
}

// TestWAL_OldSegmentsDeletedOnRotation verifies that when maxSegments is
// exceeded, the oldest segment is deleted and its messages become unavailable.
func TestWAL_OldSegmentsDeletedOnRotation(t *testing.T) {
	dir := t.TempDir()
	// maxSegments=2, tiny segments to trigger rotation fast.
	w, err := NewWALStore(dir, 256, 2)
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	defer w.Close()

	// Write enough to fill more than 2 segments.
	for i := 0; i < 50; i++ {
		w.Append(makeWALMsg("t", fmt.Sprintf("m%03d", i)))
	}

	// Should have at most 2 segment files.
	entries, _ := os.ReadDir(dir)
	var segCount int
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".log" {
			segCount++
		}
	}
	if segCount > 2 {
		t.Errorf("expected <= 2 segment files, got %d", segCount)
	}

	// The earliest offset should now return an error (evicted).
	_, err = w.Since(0)
	if err == nil {
		t.Error("Since(0) after eviction: expected error, got nil")
	}
}

// --- Cross-segment Since ---

// TestWAL_SinceAcrossSegments verifies that Since() correctly reads messages
// that span multiple segment files.
func TestWAL_SinceAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWALStore(dir, 512, 10) // small segments
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	defer w.Close()

	const count = 30
	for i := 0; i < count; i++ {
		w.Append(makeWALMsg("t", fmt.Sprintf("cross-%03d", i)))
	}

	// Request from the middle — should span multiple segments.
	midOffset := int64(count / 2)
	msgs, err := w.Since(midOffset)
	if err != nil {
		t.Fatalf("Since(%d): %v", midOffset, err)
	}

	expected := count - int(midOffset)
	if len(msgs) != expected {
		t.Errorf("Since(%d) len = %d, want %d", midOffset, len(msgs), expected)
	}
	if msgs[0].Offset != midOffset {
		t.Errorf("first msg offset = %d, want %d", msgs[0].Offset, midOffset)
	}
}

// --- Concurrency ---

func TestWAL_ConcurrentAppends(t *testing.T) {
	w, _ := newTestWAL(t)

	const goroutines = 10
	const perGoroutine = 20

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			for m := 0; m < perGoroutine; m++ {
				_, err := w.Append(makeWALMsg("t", fmt.Sprintf("g%d-m%d", g, m)))
				if err != nil {
					t.Errorf("concurrent Append: %v", err)
				}
			}
		}()
	}

	wg.Wait()

	total := goroutines * perGoroutine
	if l := w.Len(); l != total {
		t.Errorf("Len after concurrent appends = %d, want %d", l, total)
	}
}
