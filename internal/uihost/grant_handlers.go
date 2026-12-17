package uihost

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

func (s *Server) shareResource(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.grantStore == nil {
		writeError(w, http.StatusServiceUnavailable, "sharing_unavailable", "Sharing persistence is unavailable")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/ui/shares/")
	parts := strings.Split(escaped, "/")
	if len(parts) != 2 {
		writeError(w, http.StatusNotFound, "not_found", "Sharing endpoint not found")
		return
	}
	artifactType, err := url.PathUnescape(parts[0])
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found", "Sharing endpoint not found")
		return
	}
	artifactID, err := url.PathUnescape(parts[1])
	if err != nil || artifactID == "" || len(artifactID) > 128 {
		writeError(w, http.StatusNotFound, "not_found", "Shared artifact not found")
		return
	}
	if _, ok := artifactTable(artifactType); !ok {
		writeError(w, http.StatusNotFound, "not_found", "Sharing endpoint not found")
		return
	}
	switch r.Method {
	case http.MethodGet:
		sharing, getErr := s.grantStore.Get(r.Context(), identity, artifactType, artifactID)
		if getErr != nil {
			s.writeSharingError(w, getErr)
			return
		}
		writeJSON(w, http.StatusOK, sharing)
	case http.MethodPut:
		var input struct {
			Grants []Grant `json:"grants"`
		}
		if !decodeStrict(w, r, 64*1024, &input) {
			writeError(w, http.StatusBadRequest, "invalid_grants", "A closed grant list is required")
			return
		}
		sharing, replaceErr := s.grantStore.Replace(r.Context(), identity, artifactType, artifactID, input.Grants)
		if replaceErr != nil {
			if errors.Is(replaceErr, ErrArtifactNotFound) || errors.Is(replaceErr, ErrShareDenied) {
				s.writeSharingError(w, replaceErr)
				return
			}
			writeError(w, http.StatusBadRequest, "invalid_grants", "Grants must use tenant, configured user, or provisioned group principals with viewer/editor roles")
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "share.replace", artifactType, artifactID, http.StatusOK)
		writeJSON(w, http.StatusOK, sharing)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPut)
	}
}

func (s *Server) writeSharingError(w http.ResponseWriter, err error) {
	status, code, message := sharingError(err)
	writeError(w, status, code, message)
}

func (s *Server) forkThread(w http.ResponseWriter, r *http.Request, identity Identity, threadID string) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	if s.chatStore == nil {
		writeError(w, http.StatusServiceUnavailable, "chat_unavailable", "Chat persistence is unavailable")
		return
	}
	var input struct {
		Title string `json:"title"`
	}
	if !decodeStrict(w, r, 4096, &input) {
		writeError(w, http.StatusBadRequest, "invalid_fork", "Fork request is invalid")
		return
	}
	thread, err := s.chatStore.ForkThread(r.Context(), identity, threadID, randomID("chat_"), strings.TrimSpace(input.Title))
	if err != nil {
		s.writeChatError(w, err)
		return
	}
	s.recordDashboardAudit(r.Context(), identity, "chat.fork", "chat", thread.ID, http.StatusCreated)
	writeJSON(w, http.StatusCreated, thread)
}
