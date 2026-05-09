// WALStore is a disk-backed, append-only message log implementing the Store
// interface. It replaces MemoryLog when STORAGE_MODE=wal.
//
// Structure on disk:
//
//   data/
//   └── <topic-name>/
//       ├── 00000000000000000000.log   ← segment starting at offset 0
//       ├── 00000000000000001000.log   ← segment starting at offset 1000
//       └── 00000000000000002000.log   ← active segment (being written to)
//
// Each segment file is named by its base offset, zero-padded to 20 digits.
// This means directory listings are automatically in chronological order,
// which simplifies recovery, we just sort the filenames.
//
// Concurrency model:
// WALStore uses a single sync.RWMutex. Appends take a write lock (they modify
// the active segment and may trigger rotation). Since() and Len() take a read
// lock. This is the same model as MemoryLog, simple and correct.
//
// Crash recovery:
// On startup, WALStore scans the topic directory for segment files and opens
// them in order. Each segment rebuilds its own index by scanning its file.
// Partial writes at the end of the active segment (from a previous crash) are
// detected and truncated during index rebuild in segment.go. This gives us
// "at-least-once write" semantics: a message is either fully written and
// recoverable, or it's truncated and never seen. We never return a partial
// message to a subscriber.
//
// Retention:
// WALStore keeps at most maxSegments segments. When a new segment is created
// (rotation), the oldest segment is deleted if the count exceeds maxSegments.
// This bounds disk usage. The in-memory MemoryLog uses message count for
// retention; WALStore uses segment count (each segment is ~64MB by default).

package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/GordenArcher/streamq/types"
)

const (
	// segmentFileExt is the extension for segment files.
	segmentFileExt = ".log"

	// segmentNameWidth is the zero-padded width of the base offset in the
	// filename. 20 digits covers int64 max (9,223,372,036,854,775,807).
	segmentNameWidth = 20
)

// WALStore is a disk-backed append-only log for a single topic.
type WALStore struct {
	mu sync.RWMutex

	// dir is the directory where this topic's segment files are stored.
	// e.g. "./data/payments"
	dir string

	// segments holds all open/known segments in offset order.
	// segments[len-1] is always the active (writable) segment.
	segments []*segment

	// maxSegmentSize is the byte threshold at which the active segment
	// is rotated (closed and a new one opened).
	maxSegmentSize int64

	// maxSegments is the maximum number of segments to retain.
	// Older segments beyond this count are deleted on rotation.
	maxSegments int
}

// NewWALStore creates or opens a WAL store for a topic in the given directory.
//
// If the directory already contains segment files (e.g. broker restart),
// they are opened and their indexes rebuilt for replay.
// If the directory is empty or new, a fresh segment is created.
func NewWALStore(dir string, maxSegmentSize int64, maxSegments int) (*WALStore, error) {
	// Create the topic directory if it doesn't exist.
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("wal: create dir %q: %w", dir, err)
	}

	w := &WALStore{
		dir:            dir,
		maxSegmentSize: maxSegmentSize,
		maxSegments:    maxSegments,
	}

	// Discover and open existing segment files.
	if err := w.loadSegments(); err != nil {
		return nil, fmt.Errorf("wal: load segments: %w", err)
	}

	// If no segments exist (fresh topic), create the first one at offset 0.
	if len(w.segments) == 0 {
		if err := w.createSegment(0); err != nil {
			return nil, fmt.Errorf("wal: create initial segment: %w", err)
		}
	}

	return w, nil
}

// loadSegments finds all .log files in the topic directory, sorts them by
// base offset, and opens each one (rebuilding its index in the process).
func (w *WALStore) loadSegments() error {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return fmt.Errorf("read dir: %w", err)
	}

	// Collect segment base offsets from filenames.
	var baseOffsets []int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), segmentFileExt) {
			continue
		}
		name := strings.TrimSuffix(e.Name(), segmentFileExt)
		offset, err := strconv.ParseInt(strings.TrimLeft(name, "0")+"0", 10, 64)
		if err != nil {
			continue // skip files with unexpected names
		}
		// Handle the all-zeros case (offset 0).
		if strings.Trim(name, "0") == "" {
			offset = 0
		} else {
			offset, err = strconv.ParseInt(strings.TrimLeft(name, "0"), 10, 64)
			if err != nil {
				continue
			}
		}
		baseOffsets = append(baseOffsets, offset)
	}

	// Sort ascending so we open segments in chronological order.
	sort.Slice(baseOffsets, func(i, j int) bool {
		return baseOffsets[i] < baseOffsets[j]
	})

	for _, baseOffset := range baseOffsets {
		path := w.segmentPath(baseOffset)
		seg, err := openSegment(path, baseOffset)
		if err != nil {
			return fmt.Errorf("open segment at offset %d: %w", baseOffset, err)
		}
		w.segments = append(w.segments, seg)
	}

	return nil
}

// createSegment creates a new segment file starting at baseOffset and appends
// it to the segments slice. If creating this segment would exceed maxSegments,
// the oldest segment is deleted first.
func (w *WALStore) createSegment(baseOffset int64) error {
	path := w.segmentPath(baseOffset)
	seg, err := createSegment(path, baseOffset)
	if err != nil {
		return err
	}
	w.segments = append(w.segments, seg)

	// Enforce retention: delete oldest segment if over the limit.
	// We keep at least 1 segment (the active one) no matter what.
	for len(w.segments) > w.maxSegments && len(w.segments) > 1 {
		oldest := w.segments[0]
		w.segments = w.segments[1:]

		// Close (no-op if already closed) then delete from disk.
		oldest.close()
		if err := os.Remove(oldest.path); err != nil && !os.IsNotExist(err) {
			// Log but don't fail, stale segment files are recoverable.
			fmt.Printf("wal: failed to delete old segment %q: %v\n", oldest.path, err)
		}
	}

	return nil
}

// activeSegment returns the segment currently being written to.
// Always the last element in the segments slice.
// Caller must hold at least a read lock.
func (w *WALStore) activeSegment() *segment {
	return w.segments[len(w.segments)-1]
}

// Append implements Store.Append.
// Assigns the next offset, writes to the active segment, and rotates
// if the segment has exceeded maxSegmentSize.
func (w *WALStore) Append(msg types.Message) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	active := w.activeSegment()

	// Assign the next absolute offset.
	offset := active.nextOffset
	msg.Offset = offset

	// Write to the active segment.
	if err := active.append(msg); err != nil {
		return 0, fmt.Errorf("wal: append to segment: %w", err)
	}

	// Rotate if the active segment has hit the size threshold.
	// We flush before closing so no data is lost in the write buffer.
	if active.size >= w.maxSegmentSize {
		if err := active.close(); err != nil {
			return 0, fmt.Errorf("wal: close full segment: %w", err)
		}
		// New segment starts at the next offset.
		if err := w.createSegment(offset + 1); err != nil {
			return 0, fmt.Errorf("wal: rotate segment: %w", err)
		}
	}

	return offset, nil
}

// Since implements Store.Since.
// Returns all messages across all retained segments with offset >= fromOffset.
//
// Strategy:
//  1. Find the first segment that could contain fromOffset (binary search
//     on base offsets).
//  2. Read from that segment onward, collecting messages.
//  3. Continue into subsequent segments until all are exhausted.
func (w *WALStore) Since(fromOffset int64) ([]types.Message, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if len(w.segments) == 0 {
		return []types.Message{}, nil
	}

	// Check if fromOffset is before the earliest retained segment.
	earliest := w.segments[0].baseOffset
	if fromOffset < earliest {
		return nil, fmt.Errorf(
			"wal: offset %d has been deleted; earliest available offset is %d",
			fromOffset, earliest,
		)
	}

	// Find the index of the first segment whose baseOffset <= fromOffset.
	// We want the segment that contains fromOffset, which is the last segment
	// whose baseOffset is <= fromOffset.
	segIdx := 0
	for i, seg := range w.segments {
		if seg.baseOffset <= fromOffset {
			segIdx = i
		}
	}

	// Read from segIdx through all subsequent segments.
	var result []types.Message
	for _, seg := range w.segments[segIdx:] {
		msgs, err := seg.readFrom(fromOffset)
		if err != nil {
			return nil, fmt.Errorf("wal: read segment %q: %w", seg.path, err)
		}
		result = append(result, msgs...)
	}

	if result == nil {
		return []types.Message{}, nil
	}

	return result, nil
}

// LatestOffset implements Store.LatestOffset.
func (w *WALStore) LatestOffset() int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if len(w.segments) == 0 {
		return -1
	}
	next := w.activeSegment().nextOffset
	if next == w.segments[0].baseOffset {
		// No messages written yet.
		return -1
	}
	return next - 1
}

// Len implements Store.Len.
// Returns the total number of messages across all retained segments.
// Computed by summing (nextOffset - baseOffset) per segment.
//
// Note: this is an approximation after segment deletion, messages in deleted
// segments are not counted. This is intentional: Len() is used for stats and
// metrics, not for correctness-critical operations.
func (w *WALStore) Len() int {
	w.mu.RLock()
	defer w.mu.RUnlock()

	var total int
	for _, seg := range w.segments {
		count := seg.nextOffset - seg.baseOffset
		if count > 0 {
			total += int(count)
		}
	}
	return total
}

// Close implements Store.Close.
// Flushes and syncs all segments, closes file handles.
// Called when the topic is deleted or the broker shuts down.
func (w *WALStore) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var firstErr error
	for _, seg := range w.segments {
		if err := seg.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// segmentPath returns the full file path for a segment with the given base offset.
// Filename format: 20-digit zero-padded offset + ".log"
// e.g. offset 1000 → "00000000000000001000.log"
func (w *WALStore) segmentPath(baseOffset int64) string {
	name := fmt.Sprintf("%0*d%s", segmentNameWidth, baseOffset, segmentFileExt)
	return filepath.Join(w.dir, name)
}

// compile-time assertion: WALStore must implement Store.
var _ Store = (*WALStore)(nil)
