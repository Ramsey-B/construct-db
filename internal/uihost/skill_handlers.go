package uihost

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

type skillInput struct {
	ExpectedRevision int64         `json:"expected_revision"`
	Name             string        `json:"name"`
	Description      string        `json:"description"`
	Body             string        `json:"body"`
	Defaults         SkillDefaults `json:"defaults"`
}

func (s *Server) skillCollection(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.skillStore == nil {
		writeError(w, http.StatusServiceUnavailable, "skill_unavailable", "Skill persistence is unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		items, err := s.skillStore.List(r.Context(), identity)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "skill_store_failed", "Skills could not be loaded")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"skills": items})
	case http.MethodPost:
		var input skillInput
		if !decodeStrict(w, r, 48*1024, &input) {
			writeError(w, http.StatusBadRequest, "invalid_skill", "Skill input is invalid")
			return
		}
		item, err := s.skillStore.Create(r.Context(), identity, randomID("skill_"), input.Name, input.Description, input.Body, input.Defaults)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_skill", "A name and bounded markdown body with closed defaults are required")
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "skill.create", "skill", item.ID, http.StatusCreated)
		writeJSON(w, http.StatusCreated, item)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func (s *Server) skillResource(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.skillStore == nil {
		writeError(w, http.StatusServiceUnavailable, "skill_unavailable", "Skill persistence is unavailable")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/ui/skills/")
	if strings.Contains(escaped, "/") {
		writeError(w, http.StatusNotFound, "skill_not_found", "Skill not found")
		return
	}
	id, err := url.PathUnescape(escaped)
	if err != nil || id == "" || len(id) > 128 {
		writeError(w, http.StatusNotFound, "skill_not_found", "Skill not found")
		return
	}
	switch r.Method {
	case http.MethodGet:
		item, getErr := s.skillStore.Get(r.Context(), identity, id)
		if getErr != nil {
			s.writeSkillError(w, getErr)
			return
		}
		threadIDs, getErr := s.skillStore.AttachedThreadIDs(r.Context(), identity, id)
		if getErr != nil {
			s.writeSkillError(w, getErr)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"skill": item, "attached_thread_ids": threadIDs})
	case http.MethodPut:
		var input skillInput
		if !decodeStrict(w, r, 48*1024, &input) {
			writeError(w, http.StatusBadRequest, "invalid_skill", "Skill input is invalid")
			return
		}
		item, updateErr := s.skillStore.Update(r.Context(), identity, id, input.ExpectedRevision, input.Name, input.Description, input.Body, input.Defaults)
		if updateErr != nil {
			if errors.Is(updateErr, ErrSkillNotFound) || errors.Is(updateErr, ErrSkillConflict) {
				s.writeSkillError(w, updateErr)
			} else {
				writeError(w, http.StatusBadRequest, "invalid_skill", "A name and bounded markdown body with closed defaults are required")
			}
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "skill.update", "skill", item.ID, http.StatusOK)
		writeJSON(w, http.StatusOK, item)
	case http.MethodDelete:
		var input struct {
			ExpectedRevision int64 `json:"expected_revision"`
		}
		if !decodeStrict(w, r, 4096, &input) || input.ExpectedRevision < 1 {
			writeError(w, http.StatusBadRequest, "invalid_skill", "Expected revision is required")
			return
		}
		if deleteErr := s.skillStore.Delete(r.Context(), identity, id, input.ExpectedRevision); deleteErr != nil {
			s.writeSkillError(w, deleteErr)
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "skill.delete", "skill", id, http.StatusNoContent)
		w.WriteHeader(http.StatusNoContent)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPut, http.MethodDelete)
	}
}

func (s *Server) threadSkills(w http.ResponseWriter, r *http.Request, identity Identity, threadID string) {
	if s.skillStore == nil {
		writeError(w, http.StatusServiceUnavailable, "skill_unavailable", "Skill persistence is unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		items, err := s.skillStore.ListAttached(r.Context(), identity, threadID)
		if err != nil {
			s.writeSkillError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"skills": items})
	case http.MethodPost:
		var input struct {
			SkillID string `json:"skill_id"`
		}
		if !decodeStrict(w, r, 4096, &input) || input.SkillID == "" || len(input.SkillID) > 128 {
			writeError(w, http.StatusBadRequest, "invalid_skill", "A valid skill id is required")
			return
		}
		if err := s.skillStore.Attach(r.Context(), identity, threadID, input.SkillID); err != nil {
			s.writeSkillError(w, err)
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "skill.attach", "skill", input.SkillID, http.StatusNoContent)
		w.WriteHeader(http.StatusNoContent)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func (s *Server) detachThreadSkill(w http.ResponseWriter, r *http.Request, identity Identity, threadID, skillID string) {
	if r.Method != http.MethodDelete {
		methodNotAllowed(w, http.MethodDelete)
		return
	}
	if s.skillStore == nil {
		writeError(w, http.StatusServiceUnavailable, "skill_unavailable", "Skill persistence is unavailable")
		return
	}
	if err := s.skillStore.Detach(r.Context(), identity, threadID, skillID); err != nil {
		s.writeSkillError(w, err)
		return
	}
	s.recordDashboardAudit(r.Context(), identity, "skill.detach", "skill", skillID, http.StatusNoContent)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) writeSkillError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrSkillNotFound), errors.Is(err, ErrChatNotFound), errors.Is(err, ErrArtifactNotFound):
		writeError(w, http.StatusNotFound, "skill_not_found", "Skill or thread not found")
	case errors.Is(err, ErrShareDenied):
		writeError(w, http.StatusForbidden, "share_denied", "Viewer access is read-only")
	case errors.Is(err, ErrSkillConflict):
		writeError(w, http.StatusConflict, "revision_conflict", "Skill changed elsewhere; reload before retrying")
	case errors.Is(err, ErrSkillLimit):
		writeError(w, http.StatusConflict, "skill_limit", "A chat can attach at most eight skills")
	default:
		writeError(w, http.StatusInternalServerError, "skill_store_failed", "Skill operation failed")
	}
}
