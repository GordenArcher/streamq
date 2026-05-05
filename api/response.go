package api

import (
	"encoding/json"
	"net/http"
)

// These live here for now. In a larger codebase they'd be in api/

// envelope is the standard JSON response wrapper for all API responses.
type envelope struct {
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	Data    any    `json:"data,omitempty"`
}

// writeSuccess writes a 2xx JSON response with the standard envelope.
func writeSuccess(w http.ResponseWriter, code int, data any, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(envelope{
		Status:  "success",
		Message: message,
		Data:    data,
	})
}

// writeError writes a 4xx/5xx JSON response with the standard envelope.
func writeError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(envelope{
		Status:  "error",
		Message: message,
	})
}
