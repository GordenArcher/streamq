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

package config

import (
	"fmt"
	"strconv"

	"github.com/GordenArcher/godenv"
)

// Config holds all runtime configuration values for the server.
// Fields are exported so any package can read them, but the struct is only
// ever populated once via Load(), treat it as immutable after that.
type Config struct {
	// ServerPort is the TCP port the HTTP server binds to.
	ServerPort string

	// MaxMessageRetention is the maximum number of messages stored per topic
	// before old messages start getting evicted. Controls memory usage.
	MaxMessageRetention int

	// LogLevel controls verbosity: "debug", "info", "warn", "error".
	LogLevel string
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

	return &Config{
		ServerPort:          port,
		MaxMessageRetention: maxRetention,
		LogLevel:            logLevel,
	}, nil
}
