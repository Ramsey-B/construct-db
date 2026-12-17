package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

type dashboardHome struct {
	DashboardID string `json:"dashboard_id"`
	Revision    int64  `json:"revision"`
}

func (s *DashboardStore) Home(ctx context.Context, identity Identity) (dashboardHome, error) {
	var home dashboardHome
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(value->>'default_dashboard_id',''),revision FROM ui.preferences WHERE tenant_id=$1 AND user_id=$2`, identity.TenantID, identity.UserID).Scan(&home.DashboardID, &home.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return home, nil
	}
	if err != nil {
		return home, err
	}
	if home.DashboardID != "" {
		if _, err = artifactAccess(ctx, s.db, identity, "dashboard", home.DashboardID); errors.Is(err, ErrArtifactNotFound) {
			home.DashboardID = ""
			err = nil
		}
	}
	return home, err
}

// Serialize initialization with the user's preference row, so tabs/retries create
// exactly one private starter. Existing preferences and dashboards are preserved.
func (s *DashboardStore) InitializeHome(ctx context.Context, identity Identity) (dashboardHome, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return dashboardHome{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.preferences(tenant_id,user_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, identity.TenantID, identity.UserID); err != nil {
		return dashboardHome{}, err
	}
	var home dashboardHome
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(value->>'default_dashboard_id',''),revision FROM ui.preferences WHERE tenant_id=$1 AND user_id=$2 FOR UPDATE`, identity.TenantID, identity.UserID).Scan(&home.DashboardID, &home.Revision); err != nil {
		return home, err
	}
	if home.DashboardID != "" {
		if _, err = artifactAccess(ctx, tx, identity, "dashboard", home.DashboardID); err == nil {
			return home, tx.Commit()
		} else if !errors.Is(err, ErrArtifactNotFound) {
			return home, err
		}
	}
	home.DashboardID = randomID("dash_")
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.dashboards(tenant_id,id,owner_user_id,name,description) VALUES($1,$2,$3,'Overview','Your workspace at a glance')`, identity.TenantID, home.DashboardID, identity.UserID); err != nil {
		return home, err
	}
	component, _ := json.Marshal(widgetComponent{Kind: "text", Encoding: map[string]string{}, Text: "# Make this space yours\nAdd a table, chart, metric or gauge to explore your data. Use text panels for notes and context.\n\nCreate more dashboards for different teams or topics, and choose any dashboard as your home."})
	layout, _ := json.Marshal(packDashboardWidgets([]DashboardWidget{{Component: widgetComponent{Kind: "text"}, Layout: dashboardLayout{Hint: "full"}}})[0].Layout)
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.widgets(tenant_id,id,dashboard_id,name,component,queries,layout) VALUES($1,$2,$3,'Welcome',$4,'[]',$5)`, identity.TenantID, randomID("dwidget_"), home.DashboardID, string(component), string(layout)); err != nil {
		return home, err
	}
	if err = tx.QueryRowContext(ctx, `UPDATE ui.preferences SET value=value || jsonb_build_object('default_dashboard_id',$3::text),revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND user_id=$2 RETURNING revision`, identity.TenantID, identity.UserID, home.DashboardID).Scan(&home.Revision); err != nil {
		return home, err
	}
	return home, tx.Commit()
}

func (s *DashboardStore) SetHome(ctx context.Context, identity Identity, id string, expected int64) (dashboardHome, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return dashboardHome{}, err
	}
	defer tx.Rollback()
	if _, err = artifactAccess(ctx, tx, identity, "dashboard", id); err != nil {
		return dashboardHome{}, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO ui.preferences(tenant_id,user_id,revision) VALUES($1,$2,0) ON CONFLICT DO NOTHING`, identity.TenantID, identity.UserID); err != nil {
		return dashboardHome{}, err
	}
	home := dashboardHome{DashboardID: id}
	err = tx.QueryRowContext(ctx, `UPDATE ui.preferences SET value=value || jsonb_build_object('default_dashboard_id',$3::text),revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND user_id=$2 AND revision=$4 RETURNING revision`, identity.TenantID, identity.UserID, id, expected).Scan(&home.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return home, ErrDashboardConflict
	}
	if err != nil {
		return home, err
	}
	return home, tx.Commit()
}

func (s *Server) dashboardHomeResource(w http.ResponseWriter, r *http.Request, identity Identity) {
	if s.dashboardStore == nil {
		writeError(w, 503, "dashboard_unavailable", "Dashboard persistence is unavailable")
		return
	}
	var home dashboardHome
	var err error
	switch r.Method {
	case http.MethodGet:
		home, err = s.dashboardStore.Home(r.Context(), identity)
	case http.MethodPost:
		home, err = s.dashboardStore.InitializeHome(r.Context(), identity)
	case http.MethodPut:
		var input struct {
			DashboardID      string `json:"dashboard_id"`
			ExpectedRevision int64  `json:"expected_revision"`
		}
		if !decodeStrict(w, r, 4096, &input) || input.DashboardID == "" || len(input.DashboardID) > 128 || input.ExpectedRevision < 0 {
			writeError(w, 400, "invalid_dashboard", "Choose a dashboard and provide the preference revision")
			return
		}
		home, err = s.dashboardStore.SetHome(r.Context(), identity, input.DashboardID, input.ExpectedRevision)
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost, http.MethodPut)
		return
	}
	if err != nil {
		s.writeDashboardError(w, err)
		return
	}
	writeJSON(w, 200, home)
}

type dashboardPanelInput struct {
	Name             string   `json:"name"`
	Description      string   `json:"description"`
	Kind             string   `json:"kind"`
	Question         string   `json:"question"`
	Collection       string   `json:"collection"`
	Text             string   `json:"text"`
	LayoutHint       string   `json:"layout_hint"`
	ExpectedRevision int64    `json:"expected_revision"`
	Min              *float64 `json:"min,omitempty"`
	Max              *float64 `json:"max,omitempty"`
}

func validPanelInput(input dashboardPanelInput) bool {
	if !validTitle(input.Name) || len([]rune(input.Description)) > 1024 || len(input.Collection) > 512 {
		return false
	}
	if input.LayoutHint != "" && input.LayoutHint != "kpi" && input.LayoutHint != "half" && input.LayoutHint != "full" {
		return false
	}
	if input.Kind == "text" {
		return strings.TrimSpace(input.Text) != "" && len(input.Text) <= 32768 && input.Question == "" && input.Collection == ""
	}
	return widgetKinds[input.Kind] && strings.TrimSpace(input.Question) != "" && len(input.Question) <= 32768 && input.Text == "" && (input.Min == nil || input.Max == nil || *input.Min < *input.Max)
}

func (s *Server) buildDashboardPanel(ctx context.Context, identity Identity, authorization, dashboardID string, input dashboardPanelInput) (inChatWidget, error) {
	if input.Kind == "text" {
		return inChatWidget{Title: strings.TrimSpace(input.Name), Description: strings.TrimSpace(input.Description), Component: widgetComponent{Kind: "text", Text: input.Text, Encoding: map[string]string{}}}, nil
	}
	request := buildWidgetQuestionRequest(strings.TrimSpace(input.Question), strings.TrimSpace(input.Collection))
	body, _ := json.Marshal(request)
	s.dashboardStore.RecordPlannerRefresh(context.WithoutCancel(ctx), identity, dashboardID)
	raw, status, err := s.callV2(ctx, authorization, http.MethodPost, "/v2/questions", body)
	if err != nil {
		return inChatWidget{}, errors.New("ConstructDB is unavailable. Your panel has not been saved.")
	}
	answer, err := decodeJSONObject(raw)
	if err != nil {
		return inChatWidget{}, errors.New("ConstructDB returned an unreadable answer")
	}
	if status != 200 || stringValue(answer["status"]) != "answered" {
		return inChatWidget{}, errors.New(formatConstructDBAnswer(status, answer))
	}
	widget, err := bindWidget(chatWidgetRequest{Kind: input.Kind, Title: input.Name, Min: input.Min, Max: input.Max}, randomID("result_"), answer, request)
	if err == nil {
		widget.Description = input.Description
		setWidgetPageCollection(&widget, answer)
	}
	return widget, err
}

func setWidgetPageCollection(widget *inChatWidget, answer map[string]any) {
	if plan, ok := answer["plan"].(map[string]any); ok {
		widget.Data.PageCollection, _ = plan["output"].(string)
		if widget.Data.PageCollection == "" {
			widget.Data.PageCollection, _ = plan["collection"].(string)
		}
	}
}

func (s *Server) editDashboardPanel(w http.ResponseWriter, r *http.Request, identity Identity, dashboardID, widgetID string, preview bool) {
	if r.Method != http.MethodPost && !(r.Method == http.MethodPut && widgetID != "") {
		methodNotAllowed(w, http.MethodPost, http.MethodPut)
		return
	}
	if _, err := requireArtifactEdit(r.Context(), s.dashboardStore.db, identity, "dashboard", dashboardID); err != nil {
		s.writeDashboardError(w, err)
		return
	}
	var input dashboardPanelInput
	if !decodeStrict(w, r, 98304, &input) || !validPanelInput(input) || (widgetID != "" && input.ExpectedRevision < 1) {
		writeError(w, 400, "invalid_panel", "Provide a title, a supported visualization, and a data question or text. Check the size and gauge range.")
		return
	}
	if widgetID != "" {
		current, err := s.dashboardStore.GetWidget(r.Context(), identity, widgetID)
		if err != nil {
			s.writeDashboardError(w, err)
			return
		}
		if current.DashboardID != dashboardID {
			s.writeDashboardError(w, ErrDashboardNotFound)
			return
		}
		if current.Revision != input.ExpectedRevision {
			s.writeDashboardError(w, ErrDashboardConflict)
			return
		}
	}
	source, err := s.buildDashboardPanel(r.Context(), identity, r.Header.Get("Authorization"), dashboardID, input)
	if err != nil {
		writeError(w, 422, "panel_query_failed", err.Error())
		return
	}
	draft := DashboardWidget{ID: "preview", DashboardID: dashboardID, Name: source.Title, Description: source.Description, Component: source.Component, Queries: []widgetQueryBinding{}, Revision: 1, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(), Layout: dashboardLayout{Hint: input.LayoutHint}}
	if source.Component.Kind != "text" {
		draft.Queries = []widgetQueryBinding{source.Query}
	}
	draft = packDashboardWidgets([]DashboardWidget{draft})[0]
	view := dashboardWidgetView{DashboardWidget: draft, State: "ready"}
	if source.Component.Kind != "text" {
		view.Render = &source
	}
	if preview {
		writeJSON(w, 200, view)
		return
	}
	status := http.StatusCreated
	if widgetID == "" {
		view.DashboardWidget, err = s.dashboardStore.AddWidget(r.Context(), identity, dashboardID, randomID("dwidget_"), source, input.LayoutHint, "current")
	} else {
		status = http.StatusOK
		view.DashboardWidget, err = s.dashboardStore.EditWidget(r.Context(), identity, dashboardID, widgetID, input.ExpectedRevision, source, input.LayoutHint)
	}
	if err != nil {
		s.writeDashboardError(w, err)
		return
	}
	if view.Render != nil {
		view.Render.WidgetID = view.ID
	}
	s.recordDashboardAudit(r.Context(), identity, "widget.save", "dashboard_widget", view.ID, status)
	writeJSON(w, status, view)
}

func (s *DashboardStore) Rename(ctx context.Context, identity Identity, id string, expected int64, name, description string) error {
	if _, err := requireArtifactEdit(ctx, s.db, identity, "dashboard", id); err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE ui.dashboards SET name=$4,description=$5,revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND id=$2 AND revision=$3`, identity.TenantID, id, expected, name, description)
	if err != nil {
		return err
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return ErrDashboardConflict
	}
	return nil
}

func (s *DashboardStore) EditWidget(ctx context.Context, identity Identity, dashboardID, id string, expected int64, source inChatWidget, hint string) (DashboardWidget, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DashboardWidget{}, err
	}
	defer tx.Rollback()
	if _, err = requireArtifactEdit(ctx, tx, identity, "dashboard", dashboardID); err != nil {
		return DashboardWidget{}, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT id FROM ui.dashboards WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, dashboardID).Scan(&dashboardID); err != nil {
		return DashboardWidget{}, err
	}
	widgets, err := listWidgetsTx(ctx, tx, identity.TenantID, dashboardID)
	if err != nil {
		return DashboardWidget{}, err
	}
	index := -1
	for i := range widgets {
		if widgets[i].ID == id && widgets[i].Revision == expected {
			index = i
		}
	}
	if index < 0 {
		return DashboardWidget{}, ErrDashboardConflict
	}
	widget := &widgets[index]
	widget.Name = source.Title
	widget.Description = source.Description
	widget.Component = source.Component
	widget.Queries = []widgetQueryBinding{}
	widget.LastSuccessfulAt = nil
	if source.Component.Kind != "text" {
		binding := source.Query
		binding.RefreshPolicy = "current"
		widget.Queries = []widgetQueryBinding{binding}
		if answeredAt := bindingAnsweredAt(binding); !answeredAt.IsZero() {
			widget.LastSuccessfulAt = &answeredAt
		}
	}
	nextHint := normalizeLayoutHint(hint, source.Component.Kind)
	if widget.Layout.Hint != nextHint {
		widget.Layout.Width, widget.Layout.Height = layoutSize(nextHint)
	}
	widget.Layout.Hint = nextHint
	component, _ := json.Marshal(widget.Component)
	queries, _ := json.Marshal(widget.Queries)
	if _, err = tx.ExecContext(ctx, `UPDATE ui.widgets SET name=$4,description=$5,component=$6,queries=$7,last_successful_at=$8 WHERE tenant_id=$1 AND dashboard_id=$2 AND id=$3`, identity.TenantID, dashboardID, id, widget.Name, widget.Description, string(component), string(queries), widget.LastSuccessfulAt); err != nil {
		return DashboardWidget{}, err
	}
	widgets = packDashboardWidgets(widgets)
	if err = persistLayouts(ctx, tx, identity.TenantID, dashboardID, widgets); err != nil {
		return DashboardWidget{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE ui.dashboards SET revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND id=$2`, identity.TenantID, dashboardID); err != nil {
		return DashboardWidget{}, err
	}
	if err = tx.Commit(); err != nil {
		return DashboardWidget{}, err
	}
	return s.GetWidget(ctx, identity, id)
}
