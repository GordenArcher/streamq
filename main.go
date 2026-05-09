// streamq — a lightweight in-memory message broker with WebSocket and SSE delivery.
//
// Startup sequence:
//  1. Load config (godenv reads .env)
//  2. Build StoreFactory based on STORAGE_MODE config
//  3. Create broker (topic registry + consumer group registry)
//  4. Build router (inject broker into handlers)
//  5. Start HTTP server
//
// Why is main.go so thin?
// All real logic lives in config/, broker/, api/, and delivery/. main.go is
// purely wiring: it instantiates dependencies and starts the server. This
// makes it easy to write integration tests that bypass main entirely, just
// create a broker and router directly in the test file.
//
// Graceful shutdown:
// We listen for SIGINT/SIGTERM and give in-flight requests up to 10 seconds
// to complete before the process exits. This matters for long-lived SSE/WS
// connections: without graceful shutdown, the OS kills the process while
// subscribers are mid-stream, causing abrupt disconnects without close frames.
//
// v2 change: creates a Metrics instance at startup and injects it into both
// the broker and the router. The single metrics instance is shared so all
// instrumentation points write to the same registry that /metrics serves.
//
// v3 changes:
//   - Builds a StoreFactory based on STORAGE_MODE config and injects it
//     into the broker. The broker never imports config or store directly —
//     it only knows about the factory function.
//   - Calls broker.Shutdown() on graceful exit to flush WAL segments.

package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/GordenArcher/streamq/api"
	"github.com/GordenArcher/streamq/broker"
	"github.com/GordenArcher/streamq/config"
	"github.com/GordenArcher/streamq/metrics"
	"github.com/GordenArcher/streamq/store"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		// If .env is missing and no env vars are set, we still start with
		// defaults. Only hard failures (malformed values) exit here.
		log.Printf("warning: config load issue: %v — using defaults", err)

		// Provide a fallback config rather than crashing on a missing .env.
		cfg = &config.Config{
			ServerPort:          "8080",
			MaxMessageRetention: 1000,
			LogLevel:            "info",
			StorageMode:         config.StorageModeMemory,
			WALDir:              "./data",
			WALSegmentSize:      64 * 1024 * 1024,
			WALMaxSegments:      10,
		}
	}

	fmt.Printf("streamq v3 starting\n")
	fmt.Printf("  port:          %s\n", cfg.ServerPort)
	fmt.Printf("  log level:     %s\n", cfg.LogLevel)
	fmt.Printf("  storage mode:  %s\n", cfg.StorageMode)

	if cfg.StorageMode == config.StorageModeWAL {
		fmt.Printf("  wal dir:       %s\n", cfg.WALDir)
		fmt.Printf("  segment size:  %d bytes\n", cfg.WALSegmentSize)
		fmt.Printf("  max segments:  %d per topic\n", cfg.WALMaxSegments)
	} else {
		fmt.Printf("  max retention: %d messages/topic\n", cfg.MaxMessageRetention)
	}
	fmt.Println()

	// The factory is a closure that captures config values and creates the
	// correct store type per topic. The broker calls it on CreateTopic.
	//
	// This is the dependency inversion point: main.go knows about both
	// config and store; broker knows about neither.
	var storeFactory broker.StoreFactory

	switch cfg.StorageMode {
	case config.StorageModeWAL:
		storeFactory = func(topicName string) (store.Store, error) {
			// Each topic gets its own subdirectory under WAL_DIR.
			// e.g. ./data/payments, ./data/events
			topicDir := filepath.Join(cfg.WALDir, topicName)
			return store.NewWALStore(topicDir, cfg.WALSegmentSize, cfg.WALMaxSegments)
		}
		fmt.Println("storage: WAL mode — messages persist across restarts")

	default: // memory
		storeFactory = func(topicName string) (store.Store, error) {
			return store.NewMemoryLog(cfg.MaxMessageRetention), nil
		}
		fmt.Println("storage: memory mode — messages lost on restart")
	}

	fmt.Println()

	// Created before the broker so it can be injected into both.
	// All Prometheus collectors are registered here at startup — if any
	// registration fails (e.g. duplicate metric name), we panic immediately
	// rather than silently serving incomplete metrics.
	m := metrics.New()

	// The broker is the single instance shared across all HTTP handlers.
	// It's passed via dependency injection not stored as a global.
	// Create the broker with store factory and metrics (v3: factory + shutdown)
	b := broker.NewBroker(storeFactory, m)

	// The router gets the broker and metrics injected for all handlers.
	router := api.NewRouter(b, m)

	server := &http.Server{
		Addr:    ":" + cfg.ServerPort,
		Handler: router,

		// Timeouts prevent slow clients from holding connections indefinitely.
		// Note: ReadTimeout and WriteTimeout are intentionally not set on the
		// server level because SSE and WebSocket connections are long-lived by
		// design — a server-wide write timeout would kill them.
		// Per-connection timeouts are handled inside the delivery handlers.
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Start the server in a goroutine so we can listen for shutdown signals
	// concurrently.
	serverErr := make(chan error, 1)
	go func() {
		fmt.Printf("listening on http://localhost:%s\n", cfg.ServerPort)
		fmt.Printf("  metrics:   http://localhost:%s/metrics\n", cfg.ServerPort)
		fmt.Printf("  dashboard: http://localhost:%s/dashboard\n\n", cfg.ServerPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			serverErr <- err
		}
	}()

	// Block until we receive SIGINT (Ctrl+C) or SIGTERM (Docker/k8s stop).
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-serverErr:
		log.Fatalf("server error: %v", err)
	case sig := <-quit:
		fmt.Printf("\nreceived signal %s — shutting down gracefully\n", sig)
	}

	// Give active connections up to 10 seconds to finish.
	// Long-lived SSE/WS connections will be closed by the OS after this
	// deadline even if they haven't received a clean close frame.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("http shutdown error: %v", err)
	}

	// Flush and sync all WAL segments before exit.
	// For memory mode this is a no-op. For WAL mode this ensures buffered
	// writes hit disk, prevents message loss on graceful shutdown.
	fmt.Println("flushing stores...")
	b.Shutdown()

	fmt.Println("streamq stopped")
}
