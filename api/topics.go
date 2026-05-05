// HTTP handlers for topic lifecycle: create, list, get, delete.
//
// Response envelope:
// All responses follow a consistent JSON envelope:
//   { "status": "success"|"error", "data": ..., "message": "..." }
//
// Why a consistent envelope?
// Consumers of the API (SDKs, scripts, dashboards) can always parse the outer
// wrapper reliably. The "status" field lets clients check success/failure
// without inspecting HTTP status codes, which some environments (JavaScript
// fetch, some HTTP proxies) obscure.

package api

import (
	"encoding/json"
	"net/http"

	"github.com/GordenArcher/streamq/broker"
)

// TopicHandler handles all topic CRUD routes.
// It holds a reference to the broker, which owns the topic registry.
type TopicHandler struct {
	broker *broker.Broker
}

// createTopicRequest is the expected JSON body for POST /topics.
type createTopicRequest struct {
	Name string `json:"name"`
}

// Create handles POST /topics.
// Creates a new topic. Returns 409 if the topic already exists.
func (h *TopicHandler) Create(w http.ResponseWriter, r *http.Request) {
	var req createTopicRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "topic name is required")
		return
	}

	if err := h.broker.CreateTopic(req.Name); err != nil {
		// The broker returns an error for duplicate topics.
		// 409 Conflict is the correct HTTP status for "resource already exists".
		writeError(w, http.StatusConflict, err.Error())
		return
	}

	writeSuccess(w, http.StatusCreated, map[string]string{
		"name": req.Name,
	}, "topic created")
}

// List handles GET /topics.
// Returns stats for all topics. Always returns a JSON array, never null.
func (h *TopicHandler) List(w http.ResponseWriter, r *http.Request) {
	stats := h.broker.ListTopics()
	writeSuccess(w, http.StatusOK, stats, "")
}

// Get handles GET /topics/{name}.
// Returns stats for a single topic.
func (h *TopicHandler) Get(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")

	topic, ok := h.broker.GetTopic(name)
	if !ok {
		writeError(w, http.StatusNotFound, "topic not found")
		return
	}

	writeSuccess(w, http.StatusOK, topic.Stats(), "")
}

// Delete handles DELETE /topics/{name}.
// Deletes the topic and disconnects all subscribers.
func (h *TopicHandler) Delete(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")

	if err := h.broker.DeleteTopic(name); err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	writeSuccess(w, http.StatusOK, nil, "topic deleted")
}
