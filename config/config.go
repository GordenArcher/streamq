// Centralises all runtime configuration for streamq.
//
// Why a dedicated config package?
// Scattering os.Getenv() calls across handlers and broker code creates two
// problems: (1) you can't see all config in one place, and (2) missing or
// malformed env values blow up deep inside business logic instead of at
// startup where they're easy to catch. Loading everything here and
// validating at boot means the server either starts correctly or fails fast
// with a clear error, no surprises at 3am.
//
// Why godenv?
// It's a zero-dependency env loader built by the same author as this project.
// Using it here is also a natural integration test for the library itself.
//
// v3 additions: STORAGE_MODE, WAL_DIR, WAL_SEGMENT_SIZE, WAL_MAX_SEGMENTS.

package config

import (
	"fmt"
	"strconv"

	"github.com/GordenArcher/godenv"
)

// StorageMode controls which Store implementation the broker uses.
type StorageMode string

const (
	// StorageModeMemory uses the in-memory ring-buffer store.
	// Fast, zero disk I/O, data lost on restart.
	StorageModeMemory StorageMode = "memory"

	// StorageModeWAL uses the disk-backed write-ahead log store.
	// Survives restarts, bounded disk usage via segment rotation.
	StorageModeWAL StorageMode = "wal"
)

// Config holds all runtime configuration values for the server.
// Fields are exported so any package can read them, but the struct is only
// ever populated once via Load(), treat it as immutable after that.
type Config struct {
	// ServerPort is the TCP port the HTTP server binds to.
	ServerPort string

	// MaxMessageRetention is the maximum number of messages stored per topic
	// before old messages start getting evicted. Controls memory usage.
	// For WAL mode, this maps to MaxSegments × SegmentSize.
	MaxMessageRetention int

	// LogLevel controls verbosity: "debug", "info", "warn", "error".
	LogLevel string

	// StorageMode selects the storage backend: "memory" or "wal".
	// Defaults to "memory" so existing deployments are unaffected.
	StorageMode StorageMode

	// WALDir is the root directory for WAL segment files.
	// Each topic gets its own subdirectory: <WALDir>/<topic-name>/
	// Only used when StorageMode == "wal".
	WALDir string

	// WALSegmentSize is the byte threshold at which the active segment
	// is rotated. Default: 67108864 (64MB).
	// Smaller values = more frequent rotation = more files but faster recovery.
	// Only used when StorageMode == "wal".
	WALSegmentSize int64

	// WALMaxSegments is the maximum number of segments to retain per topic.
	// Older segments are deleted on rotation. Default: 10.
	// Controls disk usage: max disk per topic ≈ WALSegmentSize * WALMaxSegments.
	// Only used when StorageMode == "wal".
	WALMaxSegments int
}

// Load reads .env via godenv, maps values into a Config struct, and
// validates that required fields are present and well-formed.
//
// Call this once at startup (in main.go) and pass the result down.
// Do not call it per-request, env files don't change at runtime.
func Load() (*Config, error) {
	// godenv.Load() reads the .env file in the current working directory
	// and populates os.Environ. After this call, godenv.Get() works.
	if err := godenv.Load(); err != nil {
		// Not a fatal error if .env is missing in production (env vars may be
		// injected by the container runtime), but we log a warning upstream.
		// Here we return the error and let main.go decide what to do.
		return nil, fmt.Errorf("config: failed to load .env: %w", err)
	}

	// maxRetentionStr is read as a string first so we can give a clear error
	// if the value is missing or not a valid integer.
	maxRetentionStr := godenv.Get("MAX_MESSAGE_RETENTION", "1000")

	maxRetention, err := strconv.Atoi(maxRetentionStr)
	if err != nil {
		return nil, fmt.Errorf("config: MAX_MESSAGE_RETENTION must be an integer, got %q: %w", maxRetentionStr, err)
	}

	if maxRetention <= 0 {
		return nil, fmt.Errorf("config: MAX_MESSAGE_RETENTION must be > 0, got %d", maxRetention)
	}

	port := godenv.Get("SERVER_PORT", "8080")

	logLevel := godenv.Get("LOG_LEVEL", "info")

	storageModeStr := godenv.Get("STORAGE_MODE", "memory")
	storageMode := StorageMode(storageModeStr)
	if storageMode != StorageModeMemory && storageMode != StorageModeWAL {
		return nil, fmt.Errorf("config: STORAGE_MODE must be \"memory\" or \"wal\", got %q", storageModeStr)
	}

	// WAL config (only validated when mode is wal, but we load defaults regardless)
	walDir := godenv.Get("WAL_DIR", "./data")

	walSegmentSizeStr := godenv.Get("WAL_SEGMENT_SIZE", "67108864") // 64MB
	walSegmentSize, err := strconv.ParseInt(walSegmentSizeStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("config: WAL_SEGMENT_SIZE must be an integer: %w", err)
	}
	if walSegmentSize <= 0 {
		return nil, fmt.Errorf("config: WAL_SEGMENT_SIZE must be > 0")
	}

	walMaxSegmentsStr := godenv.Get("WAL_MAX_SEGMENTS", "10")
	walMaxSegments, err := strconv.Atoi(walMaxSegmentsStr)
	if err != nil {
		return nil, fmt.Errorf("config: WAL_MAX_SEGMENTS must be an integer: %w", err)
	}
	if walMaxSegments <= 0 {
		return nil, fmt.Errorf("config: WAL_MAX_SEGMENTS must be > 0")
	}

	return &Config{
		ServerPort:          port,
		MaxMessageRetention: maxRetention,
		LogLevel:            logLevel,
		StorageMode:         storageMode,
		WALDir:              walDir,
		WALSegmentSize:      walSegmentSize,
		WALMaxSegments:      walMaxSegments,
	}, nil
}
