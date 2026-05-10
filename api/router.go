// Registers all HTTP routes and wires handlers to the broker.
//
// Why use a custom ServeMux from net/http instead of a router library?
// Go 1.22 enhanced the stdlib ServeMux with method-based routing and path
// parameters ({name} syntax), which covers everything we need without a
// dependency. This is the idiomatic Go approach for services that don't need
// advanced routing features like middleware trees or route groups.
//
// Dependency injection pattern:
// All handlers are methods on handler structs that hold a *broker.Broker.
// This means:
//   - No global state (testable, just create a new broker per test)
//   - Clear ownership: the router file shows you every handler and what it needs
//   - Easy to extend: add a new dependency to a handler struct without touching
//     unrelated handlers
//
// v2 additions:
//   - GET /metrics  → Prometheus text exposition (scraped by Prometheus/Grafana)
//   - GET /dashboard → serves the embedded single-file React dashboard
//
// All handlers receive both the broker and metrics via dependency injection.

package api

import (
	"net/http"

	"github.com/GordenArcher/streamq/broker"
	"github.com/GordenArcher/streamq/metrics"
	"github.com/GordenArcher/streamq/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRouter creates and returns an http.Handler with all routes registered.
// b is the application's central broker, injected here so handlers can
// access topics and subscribers without global variables.
func NewRouter(b *broker.Broker, m *metrics.Metrics) http.Handler {
	mux := http.NewServeMux()

	// Instantiate handler structs, injecting the broker.
	topicHandler := &TopicHandler{broker: b}
	publishHandler := &PublishHandler{broker: b}
	subscribeHandler := &SubscribeHandler{broker: b, metrics: m}
	dashboardHandler := &DashboardHandler{broker: b}

	// POST   /topics          → create a topic
	// GET    /topics          → list all topics
	mux.HandleFunc("POST /topics", topicHandler.Create)
	mux.HandleFunc("GET /topics", topicHandler.List)

	// DELETE /topics/{name}   → delete a topic
	// GET    /topics/{name}   → get a single topic's stats
	mux.HandleFunc("DELETE /topics/{name}", topicHandler.Delete)
	mux.HandleFunc("GET /topics/{name}", topicHandler.Get)

	// POST /topics/{name}/publish → publish a message to a topic
	mux.HandleFunc("POST /topics/{name}/publish", publishHandler.Publish)

	// GET /topics/{name}/subscribe/ws  → WebSocket subscription
	// GET /topics/{name}/subscribe/sse → SSE subscription
	//
	// These are GET requests because they initiate a protocol upgrade
	// (WebSocket) or start a streaming response (SSE). Both connections
	// remain open for as long as the subscriber is active.
	mux.HandleFunc("GET /topics/{name}/subscribe/ws", subscribeHandler.WebSocket)
	mux.HandleFunc("GET /topics/{name}/subscribe/sse", subscribeHandler.SSE)

	// GET /metrics — Prometheus text format scraped by Prometheus server or
	// Grafana agent. Uses promhttp.HandlerFor so we serve our custom registry,
	// not the default global one (which would include unrelated metrics if
	// other libraries register to it).
	mux.Handle("GET /metrics", promhttp.HandlerFor(
		m.Registry,
		promhttp.HandlerOpts{
			// EnableOpenMetrics: true produces OpenMetrics format when the
			// scraper sends Accept: application/openmetrics-text.
			// Prometheus 2.x and Grafana Cloud both support this.
			EnableOpenMetrics: true,
		},
	))

	// GET /dashboard, serves the embedded single-file React dashboard.
	mux.HandleFunc("GET /dashboard", dashboardHandler.Serve)

	// Health check, useful for Docker/load balancer probes.
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	// Wrap the entire mux with the logger middleware so every request is logged.
	// Middleware is applied here (at the router level) rather than per-handler
	// so we don't forget to add it to new routes.
	return middleware.Logger(mux)
}
