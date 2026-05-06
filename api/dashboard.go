// Serves the embedded single-file React dashboard.
//
// go:embed bakes api/web/dashboard.html into the compiled binary at build time.
// This means the Docker image needs no external files, the dashboard is
// part of the binary itself. No web server config, no static file mounts.
//
// Why embed instead of os.Open at runtime?
// - The binary is self-contained and deployable anywhere
// - No "file not found" errors if the working directory changes
// - The dashboard ships with the exact version of the broker that serves it

package api

import (
	_ "embed"
	"net/http"

	"github.com/GordenArcher/streamq/broker"
)

// dashboardHTML holds the compiled dashboard HTML file.
// The //go:embed directive is processed at compile time — the file contents
// are baked directly into the binary as a string constant.
//
//go:embed web/dashboard.html
var dashboardHTML string

// DashboardHandler serves the embedded dashboard.
type DashboardHandler struct {
	broker *broker.Broker
}

// Serve handles GET /dashboard.
// Returns the embedded HTML, the browser handles all React rendering
// client-side via CDN scripts in the HTML file.
func (h *DashboardHandler) Serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// No-cache: during development you want to see changes immediately.
	// In production, add a content hash to the URL and set a long max-age.
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(dashboardHTML))
}
