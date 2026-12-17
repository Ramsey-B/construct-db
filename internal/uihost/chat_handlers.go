package uihost

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"jsonstorage/internal/modelwire"
)

func (s *Server) handleUI(w http.ResponseWriter, r *http.Request, identity Identity) {
	if strings.HasPrefix(r.URL.EscapedPath(), "/ui/collection-icons/") {
		s.collectionIcons(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/models" {
		s.listModelsAuthorized(w, r)
		return
	}
	if r.URL.Path == "/ui/usage" {
		s.usageReport(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/threads" {
		s.threadCollection(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/memories" {
		s.memoryCollection(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/skills" {
		s.skillCollection(w, r, identity)
		return
	}
	if strings.HasPrefix(r.URL.EscapedPath(), "/ui/shares/") {
		s.shareResource(w, r, identity)
		return
	}
	if strings.HasPrefix(r.URL.EscapedPath(), "/ui/skills/") {
		s.skillResource(w, r, identity)
		return
	}
	if strings.HasPrefix(r.URL.EscapedPath(), "/ui/memories/") {
		s.memoryResource(w, r, identity)
		return
	}
	if strings.HasPrefix(r.URL.EscapedPath(), "/ui/threads/") {
		s.threadResource(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/dashboard-home" {
		s.dashboardHomeResource(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/dashboards" {
		s.dashboardCollection(w, r, identity)
		return
	}
	if strings.HasPrefix(r.URL.EscapedPath(), "/ui/dashboards/") {
		s.dashboardResource(w, r, identity)
		return
	}
	if r.URL.Path == "/ui/mentions" {
		s.dashboardMentions(w, r, identity)
		return
	}
	writeError(w, http.StatusNotFound, "not_found", "UI endpoint not found")
}

func (s *Server) listModelsAuthorized(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	choice, err := s.discoverChatModel(r.Context())
	if err != nil {
		reason := "The model connection is unavailable. Check the connection settings and try again."
		var status *modelwire.ModelDiscoveryStatusError
		if s.chatModel == nil || s.chatModel.provider == nil {
			reason = "No model is configured for this workspace. Connect a model to send messages."
		} else if errors.As(err, &status) {
			switch status.StatusCode {
			case http.StatusUnauthorized, http.StatusForbidden:
				reason = "The model provider rejected its credentials. Update the workspace API key and restart the UI service."
			case http.StatusTooManyRequests:
				reason = "The model provider is rate limiting requests. Wait a moment, then check again."
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"models": []ModelChoice{}, "unavailable_reason": reason})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"models": []ModelChoice{choice}})
}

func (s *Server) threadCollection(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.chatStore == nil {
		writeError(w, http.StatusServiceUnavailable, "chat_unavailable", "Chat persistence is unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		threads, err := s.chatStore.ListThreads(r.Context(), identity)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "chat_store_failed", "Threads could not be loaded")
			return
		}
		for i := range threads {
			if activity := s.activeTurns.activity(identity, threads[i].ID); activity != nil {
				threads[i].Activity = activity
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"threads": threads})
	case http.MethodPost:
		var input struct {
			Title string `json:"title"`
		}
		if !decodeStrict(w, r, 4096, &input) || !validTitle(input.Title) {
			writeError(w, http.StatusBadRequest, "invalid_thread", "A title between 1 and 200 characters is required")
			return
		}
		thread, err := s.chatStore.CreateThread(r.Context(), identity, randomID("chat_"), strings.TrimSpace(input.Title))
		if err != nil {
			writeError(w, http.StatusInternalServerError, "chat_store_failed", "Thread could not be created")
			return
		}
		writeJSON(w, http.StatusCreated, thread)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func (s *Server) threadResource(w http.ResponseWriter, r *http.Request, identity Identity) {
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/ui/threads/")
	parts := strings.Split(escaped, "/")
	id, err := url.PathUnescape(parts[0])
	if err != nil || id == "" || len(id) > 128 {
		writeError(w, http.StatusNotFound, "not_found", "Thread not found")
		return
	}
	if len(parts) == 2 && parts[1] == "turns" {
		if r.Method != http.MethodPost {
			methodNotAllowed(w, http.MethodPost)
			return
		}
		s.createTurn(w, r, identity, id)
		return
	}
	if len(parts) >= 2 && parts[1] == "attachments" {
		s.threadAttachments(w, r, identity, id, parts[2:])
		return
	}
	if len(parts) == 2 && parts[1] == "fork" {
		s.forkThread(w, r, identity, id)
		return
	}
	if len(parts) == 2 && parts[1] == "overrides" {
		s.threadOverrides(w, r, identity, id)
		return
	}
	if len(parts) == 2 && parts[1] == "skills" {
		s.threadSkills(w, r, identity, id)
		return
	}
	if len(parts) == 3 && parts[1] == "skills" {
		skillID, decodeErr := url.PathUnescape(parts[2])
		if decodeErr != nil || skillID == "" || len(skillID) > 128 {
			writeError(w, http.StatusNotFound, "skill_not_found", "Skill not found")
			return
		}
		s.detachThreadSkill(w, r, identity, id, skillID)
		return
	}
	if len(parts) == 2 && parts[1] == "stop" {
		s.stopTurn(w, r, identity, id)
		return
	}
	if len(parts) == 3 && parts[1] == "confirmations" {
		confirmationID, decodeErr := url.PathUnescape(parts[2])
		if decodeErr != nil || confirmationID == "" || len(confirmationID) > 128 {
			writeError(w, http.StatusNotFound, "not_found", "Confirmation not found")
			return
		}
		s.resolveTurnConfirmation(w, r, identity, id, confirmationID)
		return
	}
	if len(parts) != 1 {
		writeError(w, http.StatusNotFound, "not_found", "UI endpoint not found")
		return
	}
	if s.chatStore == nil {
		writeError(w, http.StatusServiceUnavailable, "chat_unavailable", "Chat persistence is unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		thread, messages, err := s.chatStore.GetThread(r.Context(), identity, id)
		if err != nil {
			s.writeChatError(w, err)
			return
		}
		usage, _ := s.chatStore.ThreadUsage(r.Context(), identity, id)
		confirmations, _ := s.chatStore.ListConfirmations(r.Context(), identity, id)
		skills := make([]Skill, 0)
		if s.skillStore != nil {
			skills, _ = s.skillStore.ListAttached(r.Context(), identity, id)
		}
		writeJSON(w, http.StatusOK, map[string]any{"thread": thread, "messages": messages, "context_summary": s.chatStore.ContextSummary(r.Context(), identity, id), "confirmations": confirmations, "skills": skills, "usage": map[string]int64{"prompt_tokens": usage.PromptTokens, "completion_tokens": usage.CompletionTokens}})
	case http.MethodPatch:
		var input struct {
			ExpectedRevision int64  `json:"expected_revision"`
			Title            string `json:"title"`
		}
		if !decodeStrict(w, r, 4096, &input) || input.ExpectedRevision < 1 || !validTitle(input.Title) {
			writeError(w, http.StatusBadRequest, "invalid_thread", "Expected revision and a title between 1 and 200 characters are required")
			return
		}
		thread, err := s.chatStore.RenameThread(r.Context(), identity, id, strings.TrimSpace(input.Title), input.ExpectedRevision)
		if err != nil {
			s.writeChatError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, thread)
	case http.MethodDelete:
		var input struct {
			ExpectedRevision int64 `json:"expected_revision"`
		}
		if !decodeStrict(w, r, 4096, &input) || input.ExpectedRevision < 1 {
			writeError(w, http.StatusBadRequest, "invalid_thread", "Expected revision is required")
			return
		}
		if err := s.chatStore.DeleteThread(r.Context(), identity, id, input.ExpectedRevision); err != nil {
			s.writeChatError(w, err)
			return
		}
		if s.uploads != nil {
			s.uploads.cleanup(r.Context(), identity.TenantID)
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPatch, http.MethodDelete)
	}
}

func (s *Server) threadOverrides(w http.ResponseWriter, r *http.Request, identity Identity, id string) {
	if r.Method != http.MethodPut {
		methodNotAllowed(w, http.MethodPut)
		return
	}
	var input struct {
		ExpectedRevision int64  `json:"expected_revision"`
		Model            string `json:"model"`
		Effort           string `json:"effort"`
	}
	if !decodeStrict(w, r, 4096, &input) || input.ExpectedRevision < 1 || len(input.Model) > 128 || (input.Model == "") || !validChatEffort(input.Effort) || input.Effort == "" {
		writeError(w, http.StatusBadRequest, "invalid_overrides", "Expected revision and valid model and effort overrides are required")
		return
	}
	if input.Model != "auto" {
		choice, err := s.discoverChatModel(r.Context())
		if err != nil || input.Model != choice.LogicalID {
			writeError(w, http.StatusConflict, "model_unavailable", "The selected model is not currently usable")
			return
		}
	}
	thread, err := s.chatStore.UpdateThreadOverrides(r.Context(), identity, id, input.Model, input.Effort, input.ExpectedRevision)
	if err != nil {
		s.writeChatError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, thread)
}

func (s *Server) usageReport(w http.ResponseWriter, r *http.Request, identity Identity) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	if s.usageStore == nil {
		writeError(w, http.StatusServiceUnavailable, "usage_unavailable", "Usage reporting is unavailable")
		return
	}
	report, err := s.usageStore.Report(r.Context(), identity)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "usage_store_failed", "Usage could not be loaded")
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) resolveTurnConfirmation(w http.ResponseWriter, r *http.Request, identity Identity, threadID, confirmationID string) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	var input struct {
		Decision string `json:"decision"`
	}
	if !decodeStrict(w, r, 4096, &input) || (input.Decision != "confirm" && input.Decision != "reject") {
		writeError(w, http.StatusBadRequest, "invalid_confirmation", "Decision must be confirm or reject")
		return
	}
	confirmation, err := s.chatStore.GetConfirmation(r.Context(), identity, threadID, confirmationID)
	if err != nil {
		s.writeChatError(w, err)
		return
	}
	if confirmation.Status != "pending" {
		writeError(w, http.StatusConflict, "confirmation_resolved", "This confirmation has already been resolved")
		return
	}
	if input.Decision == "reject" {
		resolved, resolveErr := s.chatStore.ResolveConfirmation(r.Context(), identity, threadID, confirmationID, "rejected")
		if resolveErr != nil {
			s.writeChatError(w, resolveErr)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"confirmation": resolved})
		return
	}
	if confirmation.Action == "memory.accept" {
		if s.memoryStore == nil {
			writeError(w, http.StatusServiceUnavailable, "memory_unavailable", "Memory persistence is unavailable")
			return
		}
		var proposal struct {
			Label  string `json:"label"`
			Body   string `json:"body"`
			Source string `json:"source"`
		}
		if json.Unmarshal(confirmation.Request, &proposal) != nil || proposal.Source != "proposed" {
			writeError(w, http.StatusBadRequest, "invalid_confirmation", "The stored memory proposal is invalid")
			return
		}
		memory, resolved, acceptErr := s.memoryStore.AcceptProposal(r.Context(), identity, threadID, confirmation, proposal.Label, proposal.Body)
		if acceptErr != nil {
			writeError(w, http.StatusInternalServerError, "memory_store_failed", "The proposed memory could not be saved")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"confirmation": resolved, "result": memory})
		return
	}
	method, endpoint, auditAction, artifactType, ok := confirmationMutation(confirmation)
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_confirmation", "The stored confirmation action is unsupported")
		return
	}
	raw, status, callErr := s.callMeaningMutation(r.Context(), identity, r.Header.Get("Authorization"), auditAction, artifactType, confirmation.ArtifactID, method, endpoint, confirmation.Request)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, "upstream_unavailable", "ConstructDB is unavailable")
		return
	}
	result := decodeJSONMap(raw, status)
	if status < 200 || status >= 300 {
		code := stringValue(result["code"])
		if code == "" {
			code = stringValue(result["error"])
		}
		if code == "" {
			code = "meaning_mutation_failed"
		}
		message := stringValue(result["message"])
		if message == "" {
			message = "ConstructDB rejected the revision-bound mutation"
		}
		writeError(w, status, code, message)
		return
	}
	resolved, resolveErr := s.chatStore.ResolveConfirmation(r.Context(), identity, threadID, confirmationID, "accepted")
	if resolveErr != nil {
		s.writeChatError(w, resolveErr)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"confirmation": resolved, "result": result})
}

func confirmationMutation(confirmation ChatConfirmation) (method, endpoint, auditAction, artifactType string, ok bool) {
	switch confirmation.Action {
	case "collection.tags.clear":
		return http.MethodPut, "/v2/collections/" + url.PathEscape(confirmation.ArtifactID) + "/tags", "collection.tags.replace", "collection_tags", true
	case "description.create":
		return http.MethodPut, "/v2/descriptions/" + url.PathEscape(confirmation.ArtifactID), "description.write", "description", true
	case "relationship.create_draft":
		return http.MethodPut, "/v2/relationships/" + url.PathEscape(confirmation.ArtifactID), "relationship.write", "relationship", true
	case "description.delete":
		return http.MethodDelete, "/v2/descriptions/" + url.PathEscape(confirmation.ArtifactID), "description.delete", "description", true
	case "relationship.approve":
		return http.MethodPost, "/v2/relationships/" + url.PathEscape(confirmation.ArtifactID) + "/approve", "relationship.approve", "relationship", true
	case "relationship.revoke":
		return http.MethodPost, "/v2/relationships/" + url.PathEscape(confirmation.ArtifactID) + "/revoke", "relationship.revoke", "relationship", true
	default:
		return "", "", "", "", false
	}
}

func (s *Server) stopTurn(w http.ResponseWriter, r *http.Request, identity Identity, threadID string) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	var input struct {
		TurnID string `json:"turn_id"`
	}
	if !decodeStrict(w, r, 4096, &input) || input.TurnID == "" || len(input.TurnID) > 128 {
		writeError(w, http.StatusBadRequest, "invalid_turn", "A valid turn id is required")
		return
	}
	if !s.activeTurns.stop(input.TurnID, identity, threadID) {
		writeError(w, http.StatusNotFound, "turn_not_found", "Active turn not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) writeChatError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrChatNotFound):
		writeError(w, http.StatusNotFound, "thread_not_found", "Thread not found")
	case errors.Is(err, ErrChatConflict):
		writeError(w, http.StatusConflict, "revision_conflict", "Thread changed elsewhere; reload before retrying")
	case errors.Is(err, ErrShareDenied):
		writeError(w, http.StatusForbidden, "read_only_shared_chat", "Shared chats are read-only; continue it as a private fork")
	default:
		writeError(w, http.StatusInternalServerError, "chat_store_failed", "Chat operation failed")
	}
}

func decodeStrict(w http.ResponseWriter, r *http.Request, limit int64, out any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	decoder.DisallowUnknownFields()
	if decoder.Decode(out) != nil {
		return false
	}
	var extra any
	return errors.Is(decoder.Decode(&extra), io.EOF)
}

func validTitle(value string) bool {
	value = strings.TrimSpace(value)
	return len(value) >= 1 && len([]rune(value)) <= 200
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
