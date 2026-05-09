// A segment is a single append-only file on disk that holds a contiguous
// range of messages for one topic.
//
// Why segments instead of one big file per topic?
// A single unbounded file would grow forever. Segments let us:
//   1. Rotate: once a segment hits WAL_SEGMENT_SIZE, close it and open a new one.
//   2. Retain: keep only the last N segments (old ones are deleted).
//   3. Recover: on restart, scan segments in order to rebuild the broker state.
//
// This is exactly how Kafka structures its log storage, each partition is
// a directory of segment files named by their base offset.
//
// Segment file layout (binary, big-endian):
// The file is a sequence of length-prefixed records:
//
//   ┌──────────────────────────────────────┐
//   │  4 bytes  │  N bytes                 │
//   │  length   │  JSON-encoded Message    │
//   └──────────────────────────────────────┘
//
// Why JSON encoding instead of a custom binary format?
// JSON is human-readable, you can hexdump or cat a segment file and read
// the messages. For a learning project this is invaluable. The tradeoff is
// size and parse speed, which matter at Kafka scale but not here.
// Switching to protobuf or a custom binary format later is a one-file change.
//
// Why a 4-byte length prefix?
// Without it, reading back requires knowing record boundaries. The length
// prefix lets the reader allocate exactly the right buffer per record without
// scanning for a delimiter. This is the standard "length-prefixed framing"
// pattern used in virtually all binary protocols (TLS, gRPC, Kafka itself).
//
// Index:
// Each segment maintains an in-memory index mapping absolute offset →
// byte position in the file. On startup the index is rebuilt by scanning
// the segment file. This lets Since() seek directly to the right position
// instead of scanning from the beginning of the file.

package store

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/GordenArcher/streamq/types"
)

// segmentHeaderSize is the number of bytes used for the length prefix.
// uint32 (4 bytes) gives a max record size of ~4GB, more than enough for
// any realistic message payload.
const segmentHeaderSize = 4

// segment represents a single segment file on disk.
// It is not goroutine-safe on its own, the WALStore coordinates access
// with its own mutex.
type segment struct {
	mu sync.RWMutex

	// path is the full filesystem path to this segment file.
	// Named by base offset: e.g. "00000000000000000000.log"
	path string

	// baseOffset is the absolute offset of the first message in this segment.
	// Used to translate absolute offsets to positions in this file's index.
	baseOffset int64

	// nextOffset is the absolute offset that will be assigned to the next
	// message appended to this segment.
	nextOffset int64

	// size is the current byte size of the segment file.
	// Used to decide when to rotate to a new segment.
	size int64

	// file is the open file handle for appending.
	// Nil for read-only (closed) segments that are kept for replay.
	file *os.File

	// writer wraps file with a buffer to reduce syscall frequency.
	// Each Append call writes to the buffer; the buffer flushes to disk
	// when full or when Flush() is called explicitly.
	// Why buffer? write() syscalls are expensive. Batching them improves
	// throughput significantly under load.
	writer *bufio.Writer

	// index maps absolute offset → byte position in the file.
	// Built on open (from existing file) or updated on every Append.
	// Kept in memory for the lifetime of the segment; rebuilt on restart.
	index map[int64]int64 // offset → byte position
}

// openSegment opens an existing segment file for reading and appending,
// rebuilding its index by scanning the file contents.
// Called on broker startup for each segment file found in the WAL directory.
func openSegment(path string, baseOffset int64) (*segment, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("segment: open %q: %w", path, err)
	}

	s := &segment{
		path:       path,
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		file:       f,
		writer:     bufio.NewWriterSize(f, 64*1024), // 64KB write buffer
		index:      make(map[int64]int64),
	}

	// Rebuild the index by scanning the file from the beginning.
	// This is O(n) in the number of messages in the segment, acceptable
	// because it only happens at startup, not per-request.
	if err := s.buildIndex(); err != nil {
		f.Close()
		return nil, fmt.Errorf("segment: build index for %q: %w", path, err)
	}

	return s, nil
}

// createSegment creates a new, empty segment file at the given path.
// Called when the active segment is full and needs to rotate.
func createSegment(path string, baseOffset int64) (*segment, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("segment: create %q: %w", path, err)
	}

	return &segment{
		path:       path,
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		file:       f,
		writer:     bufio.NewWriterSize(f, 64*1024),
		index:      make(map[int64]int64),
	}, nil
}

// buildIndex scans the segment file from the beginning, reading each record
// and recording its byte position in the index. Resets nextOffset and size
// to match the actual file contents.
func (s *segment) buildIndex() error {
	// Seek to the beginning for reading.
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek: %w", err)
	}

	reader := bufio.NewReader(s.file)
	var pos int64

	for {
		// Read the 4-byte length prefix.
		var length uint32
		if err := binary.Read(reader, binary.BigEndian, &length); err != nil {
			if err == io.EOF {
				break // clean end of file
			}
			// Partial write at end of file, truncate to last good record.
			// This can happen if the process crashed mid-write. We lose the
			// partial record but keep all complete records before it.
			if err := s.file.Truncate(pos); err != nil {
				return fmt.Errorf("truncate corrupt tail: %w", err)
			}
			break
		}

		// Read the JSON payload.
		data := make([]byte, length)
		if _, err := io.ReadFull(reader, data); err != nil {
			// Partial record, truncate.
			if err := s.file.Truncate(pos); err != nil {
				return fmt.Errorf("truncate partial record: %w", err)
			}
			break
		}

		// Decode just enough to get the offset.
		var msg types.Message
		if err := json.Unmarshal(data, &msg); err != nil {
			return fmt.Errorf("corrupt record at pos %d: %w", pos, err)
		}

		// Record byte position for this offset.
		s.index[msg.Offset] = pos
		s.nextOffset = msg.Offset + 1
		pos += int64(segmentHeaderSize) + int64(length)
	}

	s.size = pos

	// Seek back to end for future appends.
	if _, err := s.file.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek to end: %w", err)
	}

	return nil
}

// append writes a message to the segment and updates the index.
// Returns the byte position of the written record (used to update size).
// Not goroutine-safe, caller holds WALStore mutex.
func (s *segment) append(msg types.Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("segment: marshal message: %w", err)
	}

	// Record the byte position of this message before writing.
	pos := s.size

	// Write 4-byte length prefix (big-endian uint32).
	var header [segmentHeaderSize]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(data)))

	if _, err := s.writer.Write(header[:]); err != nil {
		return fmt.Errorf("segment: write header: %w", err)
	}
	if _, err := s.writer.Write(data); err != nil {
		return fmt.Errorf("segment: write data: %w", err)
	}

	// Update index and counters.
	s.index[msg.Offset] = pos
	s.nextOffset = msg.Offset + 1
	s.size += int64(segmentHeaderSize) + int64(len(data))

	return nil
}

// readFrom returns all messages in this segment with offset >= fromOffset.
// Seeks to the exact byte position using the index rather than scanning
// from the beginning.
func (s *segment) readFrom(fromOffset int64) ([]types.Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Flush the write buffer first so we read data that was recently appended
	// but not yet flushed to the underlying file.
	// Why? bufio.Writer buffers writes in memory. If we open a new reader on
	// the file without flushing, we'd miss the last few messages.
	if s.writer != nil {
		if err := s.writer.Flush(); err != nil {
			return nil, fmt.Errorf("segment: flush before read: %w", err)
		}
	}

	// Find the byte position for fromOffset using the index.
	// If the exact offset isn't in the index (evicted or before this segment),
	// start from the beginning of this segment.
	startPos, ok := s.index[fromOffset]
	if !ok {
		// fromOffset is either before this segment's base or between two
		// recorded offsets. Start from baseOffset's position.
		startPos = 0
		if p, found := s.index[s.baseOffset]; found {
			startPos = p
		}
	}

	// Open a separate read-only file descriptor so we don't interfere with
	// the append file handle's position.
	rf, err := os.Open(s.path)
	if err != nil {
		return nil, fmt.Errorf("segment: open for read: %w", err)
	}
	defer rf.Close()

	if _, err := rf.Seek(startPos, io.SeekStart); err != nil {
		return nil, fmt.Errorf("segment: seek to %d: %w", startPos, err)
	}

	reader := bufio.NewReader(rf)
	var msgs []types.Message

	for {
		var length uint32
		if err := binary.Read(reader, binary.BigEndian, &length); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("segment: read length: %w", err)
		}

		data := make([]byte, length)
		if _, err := io.ReadFull(reader, data); err != nil {
			break // partial record at end stop here
		}

		var msg types.Message
		if err := json.Unmarshal(data, &msg); err != nil {
			return nil, fmt.Errorf("segment: unmarshal: %w", err)
		}

		// Skip messages before fromOffset (when we had to start from segment base).
		if msg.Offset >= fromOffset {
			msgs = append(msgs, msg)
		}
	}

	return msgs, nil
}

// flush writes the buffered writer contents to the OS page cache.
// Note: this is NOT an fsync — it gets data out of the Go buffer but the OS
// may still hold it in its page cache. For true durability, call sync().
func (s *segment) flush() error {
	if s.writer != nil {
		return s.writer.Flush()
	}
	return nil
}

// sync flushes to the OS buffer AND calls fsync to force data to disk.
// Slower than flush() but provides crash-safety guarantees.
// Called on graceful shutdown and optionally after each write in strict mode.
func (s *segment) sync() error {
	if err := s.flush(); err != nil {
		return err
	}
	if s.file != nil {
		return s.file.Sync()
	}
	return nil
}

// close flushes, syncs, and closes the segment file handle.
// After close, the segment is read-only (can still be used for replay via
// readFrom, which opens its own file descriptor).
func (s *segment) close() error {
	if s.file == nil {
		return nil
	}
	if err := s.sync(); err != nil {
		return err
	}
	err := s.file.Close()
	s.file = nil
	s.writer = nil
	return err
}
