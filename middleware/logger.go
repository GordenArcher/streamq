// HTTP request logging middleware for net/http.
//
// Why a custom middleware instead of a library?
// Using net/http stdlib means we write our own middleware chain. This is
// actually valuable: understanding how middleware wraps http.Handler is
// fundamental Go web knowledge. The pattern here (a function that takes an
// http.Handler and returns an http.Handler) is idiomatic Go, the same
// pattern used by every major Go web framework under the hood.
//
// What we log and why:
// - Method + path: the what
// - Status code: the outcome
// - Duration: latency (critical for diagnosing slow fan-out)
// - Remote address: who sent it (useful for debugging consumer connections)
//
// We use a responseWriter wrapper to capture the status code, because
// net/http's ResponseWriter doesn't expose the status code after it's been
// written.

package middleware

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"time"
)

// responseWriter wraps http.ResponseWriter to capture the status code.
// The standard http.ResponseWriter doesn't give you back the status code
// after WriteHeader is called, so we intercept it here.
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

// WriteHeader intercepts the status code before delegating to the real writer.
func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

// Flush preserves streaming support for handlers such as SSE.
func (rw *responseWriter) Flush() {
	flusher, ok := rw.ResponseWriter.(http.Flusher)
	if !ok {
		return
	}
	flusher.Flush()
}

// Hijack preserves connection upgrade support for handlers such as WebSocket.
func (rw *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := rw.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("wrapped response writer does not support hijacking")
	}
	return hijacker.Hijack()
}

// Unwrap lets net/http helpers reach the original ResponseWriter.
func (rw *responseWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

// Logger wraps an http.Handler and logs each request on completion.
//
// Usage in router.go:
//
//	http.Handle("/", middleware.Logger(myHandler))
func Logger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Wrap the ResponseWriter so we can capture the status code.
		wrapped := &responseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK, // default if WriteHeader is never called
		}

		// Call the next handler.
		next.ServeHTTP(wrapped, r)

		duration := time.Since(start)

		// Colour-code status for readability in terminal output.
		// This is a dev convenience, in production you'd send structured
		// JSON logs to a log aggregator instead.
		statusColour := "\033[32m" // green for 2xx
		if wrapped.statusCode >= 400 && wrapped.statusCode < 500 {
			statusColour = "\033[33m" // yellow for 4xx
		} else if wrapped.statusCode >= 500 {
			statusColour = "\033[31m" // red for 5xx
		}
		reset := "\033[0m"

		fmt.Printf(
			"%s[%d]%s %s %s — %s — %v\n",
			statusColour,
			wrapped.statusCode,
			reset,
			r.Method,
			r.URL.Path,
			r.RemoteAddr,
			duration,
		)
	})
}
