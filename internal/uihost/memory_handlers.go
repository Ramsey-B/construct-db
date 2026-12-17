package uihost

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

func (s *Server) memoryCollection(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.memoryStore == nil {
		writeError(w, http.StatusServiceUnavailable, "memory_unavailable", "Memory persistence is unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		memories, err := s.memoryStore.List(r.Context(), identity)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "memory_store_failed", "Memories could not be loaded")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"memories": memories})
	case http.MethodPost:
		var input struct {
			Label string `json:"label"`
			Body  string `json:"body"`
		}
		if !decodeStrict(w, r, 16*1024, &input) {
			return
		}
		memory, err := s.memoryStore.Create(r.Context(), identity, randomID("memory_"), input.Label, input.Body, "explicit")
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_memory", "Memory text is required and must fit the bounded prompt contract")
			return
		}
		writeJSON(w, http.StatusCreated, memory)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func (s *Server) memoryResource(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.memoryStore == nil {
		writeError(w, http.StatusServiceUnavailable, "memory_unavailable", "Memory persistence is unavailable")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/ui/memories/")
	id, err := url.PathUnescape(escaped)
	if err != nil || id == "" || len(id) > 128 || strings.Contains(id, "/") {
		writeError(w, http.StatusNotFound, "memory_not_found", "Memory not found")
		return
	}
	if r.Method != http.MethodDelete {
		methodNotAllowed(w, http.MethodDelete)
		return
	}
	if err = s.memoryStore.Delete(r.Context(), identity, id); errors.Is(err, ErrMemoryNotFound) {
		writeError(w, http.StatusNotFound, "memory_not_found", "Memory not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, "memory_store_failed", "Memory could not be forgotten")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
