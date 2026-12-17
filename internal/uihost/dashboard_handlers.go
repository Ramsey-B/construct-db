package uihost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type dashboardWidgetView struct {
	DashboardWidget
	State  string        `json:"state"`
	Render *inChatWidget `json:"render,omitempty"`
	Error  string        `json:"error,omitempty"`
}

type dashboardWidgetDefinition struct {
	Version     string               `json:"version"`
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Component   widgetComponent      `json:"component"`
	Queries     []widgetQueryBinding `json:"queries"`
}

func (s *Server) dashboardCollection(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.dashboardStore == nil {
		writeError(w, http.StatusServiceUnavailable, "dashboard_unavailable", "Dashboard persistence is unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		items, err := s.dashboardStore.List(r.Context(), identity)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "dashboard_store_failed", "Dashboards could not be loaded")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"dashboards": items})
	case http.MethodPost:
		var input struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		}
		if !decodeStrict(w, r, 8192, &input) || !validTitle(input.Name) || len([]rune(input.Description)) > 1024 {
			writeError(w, http.StatusBadRequest, "invalid_dashboard", "A name between 1 and 200 characters is required")
			return
		}
		item, err := s.dashboardStore.Create(r.Context(), identity, randomID("dash_"), strings.TrimSpace(input.Name), strings.TrimSpace(input.Description))
		if err != nil {
			writeError(w, http.StatusInternalServerError, "dashboard_store_failed", "Dashboard could not be created")
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "dashboard.create", "dashboard", item.ID, http.StatusCreated)
		writeJSON(w, http.StatusCreated, item)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func (s *Server) dashboardResource(w http.ResponseWriter, r *http.Request, identity Identity) {
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/ui/dashboards/")
	parts := strings.Split(escaped, "/")
	dashboardID, err := url.PathUnescape(parts[0])
	if err != nil || dashboardID == "" || len(dashboardID) > 128 {
		writeError(w, http.StatusNotFound, "dashboard_not_found", "Dashboard not found")
		return
	}
	if len(parts) == 3 && parts[1] == "widgets" && (parts[2] == "create" || parts[2] == "preview") {
		s.editDashboardPanel(w, r, identity, dashboardID, "", parts[2] == "preview")
		return
	}
	if len(parts) == 1 {
		switch r.Method {
		case http.MethodGet:
			dashboard, widgets, getErr := s.dashboardStore.Get(r.Context(), identity, dashboardID)
			if getErr != nil {
				s.writeDashboardError(w, getErr)
				return
			}
			views := make([]dashboardWidgetView, 0, len(widgets))
			for _, widget := range widgets {
				if r.URL.Query().Get("definitions") == "true" {
					state := "pending"
					if widget.Component.Kind == "text" {
						state = "ready"
					}
					views = append(views, dashboardWidgetView{DashboardWidget: widget, State: state})
				} else {
					views = append(views, s.refreshDashboardWidgetView(r.Context(), identity, r.Header.Get("Authorization"), widget))
				}
			}
			writeJSON(w, http.StatusOK, map[string]any{"dashboard": dashboard, "widgets": views})
		case http.MethodPatch:
			var input struct {
				Name             string `json:"name"`
				Description      string `json:"description"`
				ExpectedRevision int64  `json:"expected_revision"`
			}
			if !decodeStrict(w, r, 8192, &input) || !validTitle(input.Name) || len([]rune(input.Description)) > 1024 || input.ExpectedRevision < 1 {
				writeError(w, 400, "invalid_dashboard", "Provide a title and the current revision")
				return
			}
			if err := s.dashboardStore.Rename(r.Context(), identity, dashboardID, input.ExpectedRevision, strings.TrimSpace(input.Name), strings.TrimSpace(input.Description)); err != nil {
				s.writeDashboardError(w, err)
				return
			}
			s.recordDashboardAudit(r.Context(), identity, "dashboard.rename", "dashboard", dashboardID, http.StatusNoContent)
			w.WriteHeader(http.StatusNoContent)
		case http.MethodDelete:
			var input struct {
				ExpectedRevision int64 `json:"expected_revision"`
			}
			if !decodeStrict(w, r, 4096, &input) || input.ExpectedRevision < 1 {
				writeError(w, http.StatusBadRequest, "invalid_dashboard", "Expected revision is required")
				return
			}
			if deleteErr := s.dashboardStore.Delete(r.Context(), identity, dashboardID, input.ExpectedRevision); deleteErr != nil {
				s.writeDashboardError(w, deleteErr)
				return
			}
			s.recordDashboardAudit(r.Context(), identity, "dashboard.delete", "dashboard", dashboardID, http.StatusNoContent)
			w.WriteHeader(http.StatusNoContent)
		default:
			methodNotAllowed(w, http.MethodGet, http.MethodPatch, http.MethodDelete)
		}
		return
	}
	if len(parts) == 2 && parts[1] == "widgets" {
		if r.Method != http.MethodPost {
			methodNotAllowed(w, http.MethodPost)
			return
		}
		s.pinDashboardWidget(w, r, identity, dashboardID)
		return
	}
	if len(parts) == 3 && parts[1] == "widgets" {
		widgetID, decodeErr := url.PathUnescape(parts[2])
		if decodeErr != nil || widgetID == "" || len(widgetID) > 128 {
			writeError(w, http.StatusNotFound, "widget_not_found", "Dashboard widget not found")
			return
		}
		s.dashboardWidgetResource(w, r, identity, dashboardID, widgetID)
		return
	}
	if len(parts) == 4 && parts[1] == "widgets" {
		widgetID, decodeErr := url.PathUnescape(parts[2])
		if decodeErr != nil || widgetID == "" || len(widgetID) > 128 {
			writeError(w, http.StatusNotFound, "widget_not_found", "Dashboard widget not found")
			return
		}
		switch parts[3] {
		case "refresh":
			s.refreshOneDashboardWidget(w, r, identity, dashboardID, widgetID)
		case "export":
			s.exportDashboardWidget(w, r, identity, dashboardID, widgetID)
		default:
			writeError(w, http.StatusNotFound, "not_found", "UI endpoint not found")
		}
		return
	}
	writeError(w, http.StatusNotFound, "not_found", "UI endpoint not found")
}

func (s *Server) refreshOneDashboardWidget(w http.ResponseWriter, r *http.Request, identity Identity, dashboardID, widgetID string) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	stored, err := s.dashboardStore.GetWidget(r.Context(), identity, widgetID)
	if err != nil || stored.DashboardID != dashboardID {
		if err == nil {
			err = ErrDashboardNotFound
		}
		s.writeDashboardError(w, err)
		return
	}
	view := s.refreshDashboardWidgetView(r.Context(), identity, r.Header.Get("Authorization"), stored)
	s.recordDashboardAudit(r.Context(), identity, "widget.refresh", "dashboard_widget", widgetID, http.StatusOK)
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) exportDashboardWidget(w http.ResponseWriter, r *http.Request, identity Identity, dashboardID, widgetID string) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	stored, err := s.dashboardStore.GetWidget(r.Context(), identity, widgetID)
	if err != nil || stored.DashboardID != dashboardID {
		if err == nil {
			err = ErrDashboardNotFound
		}
		s.writeDashboardError(w, err)
		return
	}
	w.Header().Set("Content-Disposition", `attachment; filename="dashboard-widget.json"`)
	s.recordDashboardAudit(r.Context(), identity, "widget.export", "dashboard_widget", widgetID, http.StatusOK)
	writeJSON(w, http.StatusOK, dashboardWidgetDefinition{
		Version: "dashboard-widget-definition-v1", Name: stored.Name, Description: stored.Description,
		Component: stored.Component, Queries: stored.Queries,
	})
}

func (s *Server) pinDashboardWidget(w http.ResponseWriter, r *http.Request, identity Identity, dashboardID string) {
	var input struct {
		ThreadID      string `json:"thread_id"`
		WidgetID      string `json:"widget_id"`
		LayoutHint    string `json:"layout_hint"`
		RefreshPolicy string `json:"refresh_policy"`
	}
	if !decodeStrict(w, r, 8192, &input) || input.ThreadID == "" || input.WidgetID == "" || len(input.ThreadID) > 128 || len(input.WidgetID) > 128 {
		writeError(w, http.StatusBadRequest, "invalid_widget", "A durable thread and in-chat widget are required")
		return
	}
	source, lookupErr := s.chatStore.FindWidget(r.Context(), identity, input.ThreadID, input.WidgetID, "")
	if lookupErr != nil {
		writeError(w, http.StatusNotFound, "widget_not_found", "In-chat widget not found in this thread")
		return
	}
	item, err := s.dashboardStore.AddWidget(r.Context(), identity, dashboardID, randomID("dwidget_"), source, input.LayoutHint, input.RefreshPolicy)
	if err != nil {
		s.writeDashboardError(w, err)
		return
	}
	s.recordDashboardAudit(r.Context(), identity, "widget.pin", "dashboard_widget", item.ID, http.StatusCreated)
	writeJSON(w, http.StatusCreated, item)
}

func (s *Server) dashboardWidgetResource(w http.ResponseWriter, r *http.Request, identity Identity, dashboardID, widgetID string) {
	if r.Method == http.MethodPut {
		s.editDashboardPanel(w, r, identity, dashboardID, widgetID, false)
		return
	}
	var input struct {
		ExpectedRevision int64 `json:"expected_revision"`
		dashboardLayoutChange
	}
	if !decodeStrict(w, r, 4096, &input) || input.ExpectedRevision < 1 || !input.dashboardLayoutChange.valid() {
		writeError(w, http.StatusBadRequest, "invalid_widget", "Expected revision is required")
		return
	}
	switch r.Method {
	case http.MethodPatch:
		if err := s.dashboardStore.ChangeWidgetLayout(r.Context(), identity, dashboardID, widgetID, input.ExpectedRevision, input.dashboardLayoutChange); err != nil {
			s.writeDashboardError(w, err)
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "widget.move", "dashboard_widget", widgetID, http.StatusNoContent)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodDelete:
		if err := s.dashboardStore.DeleteWidget(r.Context(), identity, dashboardID, widgetID, input.ExpectedRevision); err != nil {
			s.writeDashboardError(w, err)
			return
		}
		s.recordDashboardAudit(r.Context(), identity, "widget.unpin", "dashboard_widget", widgetID, http.StatusNoContent)
		w.WriteHeader(http.StatusNoContent)
	default:
		methodNotAllowed(w, http.MethodPatch, http.MethodDelete)
	}
}

func (s *Server) dashboardMentions(w http.ResponseWriter, r *http.Request, identity Identity) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	dashboards, err := s.dashboardStore.List(r.Context(), identity)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "dashboard_store_failed", "Mentions could not be loaded")
		return
	}
	widgets := make([]DashboardWidget, 0)
	for _, dashboard := range dashboards {
		_, items, getErr := s.dashboardStore.Get(r.Context(), identity, dashboard.ID)
		if getErr == nil {
			widgets = append(widgets, items...)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"cards": dashboardMentionCards(dashboards, widgets, r.URL.Query().Get("q"))})
}

func (s *Server) refreshDashboardWidgetView(ctx context.Context, identity Identity, authorization string, stored DashboardWidget) dashboardWidgetView {
	view := dashboardWidgetView{DashboardWidget: stored, State: "error"}
	if stored.Component.Kind == "text" {
		view.State = "ready"
		return view
	}
	render, err := s.refreshDashboardWidget(ctx, identity, authorization, stored)
	if err != nil {
		view.Error = err.Error()
		return view
	}
	answeredAt := bindingAnsweredAt(render.Query)
	if answeredAt.IsZero() {
		answeredAt = time.Now().UTC()
	}
	_ = s.dashboardStore.MarkWidgetRefreshSuccess(context.WithoutCancel(ctx), identity, stored.DashboardID, stored.ID, answeredAt)
	view.LastSuccessfulAt = &answeredAt
	view.State, view.Render = "ready", &render
	return view
}

func (s *Server) refreshDashboardWidget(ctx context.Context, identity Identity, authorization string, stored DashboardWidget) (inChatWidget, error) {
	if len(stored.Queries) != 1 || stored.Queries[0].Version != "query-binding-v1" {
		return inChatWidget{}, errors.New("widget query binding is unsupported")
	}
	binding := stored.Queries[0]
	request := make(map[string]any, len(binding.Request)+1)
	for key, value := range binding.Request {
		request[key] = value
	}
	if binding.RefreshPolicy == "retained_snapshot" {
		followUp, ok := binding.Provenance["follow_up"].(map[string]any)
		if !ok || len(followUp) == 0 {
			return inChatWidget{}, errors.New("retained snapshot is unavailable or expired; current data was not substituted")
		}
		request["follow_up"] = followUp
	} else if binding.RefreshPolicy == "current" {
		delete(request, "follow_up")
		s.dashboardStore.RecordPlannerRefresh(context.WithoutCancel(ctx), identity, stored.DashboardID)
	} else {
		return inChatWidget{}, errors.New("widget refresh policy is unsupported")
	}
	body, _ := json.Marshal(request)
	raw, status, err := s.callV2(ctx, authorization, http.MethodPost, "/v2/questions", body)
	if err != nil {
		return inChatWidget{}, errors.New("ConstructDB is unavailable during widget refresh")
	}
	answer, err := decodeJSONObject(raw)
	if err != nil {
		return inChatWidget{}, errors.New("ConstructDB returned an unreadable widget refresh")
	}
	if status != http.StatusOK || stringValue(answer["status"]) != "answered" {
		return inChatWidget{}, fmt.Errorf("widget refresh failed closed: %s", formatConstructDBAnswer(status, answer))
	}
	requestSpec := componentWidgetRequest(stored.Name, stored.Component)
	render, err := bindWidget(requestSpec, randomID("result_"), answer, binding.Request)
	if err != nil {
		return inChatWidget{}, fmt.Errorf("widget no longer binds: %w", err)
	}
	// Keep the actual refreshed plan and snapshot together. Reusing the saved
	// provenance would sort/filter a different query than the displayed rows.
	render.Query.RefreshPolicy = binding.RefreshPolicy
	binding = render.Query

	setWidgetPageCollection(&render, answer)
	render.WidgetID, render.Title, render.Description, render.Query = stored.ID, stored.Name, stored.Description, binding
	return render, nil
}

func componentWidgetRequest(title string, component widgetComponent) chatWidgetRequest {
	request := chatWidgetRequest{Kind: component.Kind, Title: title, Encoding: component.Encoding}
	request.Stacked, _ = component.Options["stacked"].(bool)
	request.Sort, _ = component.Options["sort"].(string)
	request.Limit = int(int64Number(component.Options["limit"]))
	if value, ok := component.Options["inner_radius"].(float64); ok {
		request.InnerRadius = value
	}
	if value, ok := component.Options["min"].(float64); ok {
		request.Min = &value
	}
	if value, ok := component.Options["max"].(float64); ok {
		request.Max = &value
	}
	if columns, ok := component.Table["columns"].([]any); ok {
		for _, value := range columns {
			if name, ok := value.(string); ok {
				request.Columns = append(request.Columns, name)
			}
		}
	}
	if columns, ok := component.Table["columns"].([]string); ok {
		request.Columns = append(request.Columns, columns...)
	}
	return request
}

func (s *Server) writeDashboardError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrDashboardNotFound), errors.Is(err, ErrChatNotFound), errors.Is(err, ErrArtifactNotFound):
		writeError(w, http.StatusNotFound, "dashboard_not_found", "Dashboard or widget not found")
	case errors.Is(err, ErrShareDenied):
		writeError(w, http.StatusForbidden, "share_denied", "Viewer access is read-only")
	case errors.Is(err, ErrDashboardConflict):
		writeError(w, http.StatusConflict, "revision_conflict", "Dashboard changed elsewhere; reload before retrying")
	default:
		writeError(w, http.StatusInternalServerError, "dashboard_store_failed", "Dashboard operation failed")
	}
}

func (s *Server) recordDashboardAudit(ctx context.Context, identity Identity, action, artifactType, artifactID string, status int) {
	if s.audit == nil {
		return
	}
	result := "ok"
	if status < 200 || status >= 300 {
		result = "denied"
	}
	diff, _ := json.Marshal(map[string]int{"http_status": status})
	_ = s.audit.Append(context.WithoutCancel(ctx), AuditEvent{TenantID: identity.TenantID, UserID: identity.UserID, Action: action, ArtifactType: artifactType, ArtifactID: artifactID, Diff: diff, Result: result})
}
