package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

var (
	ErrDashboardNotFound = errors.New("dashboard not found")
	ErrDashboardConflict = errors.New("dashboard revision conflict")
)

type Dashboard struct {
	ID          string    `json:"id"`
	OwnerUserID string    `json:"owner_user_id"`
	AccessRole  string    `json:"access_role"`
	CanEdit     bool      `json:"can_edit"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Revision    int64     `json:"revision"`
	WidgetCount int       `json:"widget_count"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type dashboardLayout struct {
	Hint   string `json:"hint"`
	Order  int    `json:"order"`
	Column int    `json:"column"`
	Row    int    `json:"row"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
}

type DashboardWidget struct {
	ID               string               `json:"id"`
	DashboardID      string               `json:"dashboard_id"`
	Name             string               `json:"name"`
	Description      string               `json:"description"`
	Component        widgetComponent      `json:"component"`
	Queries          []widgetQueryBinding `json:"queries"`
	Layout           dashboardLayout      `json:"layout"`
	Revision         int64                `json:"revision"`
	CreatedAt        time.Time            `json:"created_at"`
	UpdatedAt        time.Time            `json:"updated_at"`
	LastSuccessfulAt *time.Time           `json:"last_successful_at,omitempty"`
}

type DashboardStore struct{ db *sql.DB }

func NewDashboardStore(db *sql.DB) *DashboardStore { return &DashboardStore{db: db} }

func (s *DashboardStore) List(ctx context.Context, identity Identity) ([]Dashboard, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT d.id,d.owner_user_id,d.name,d.description,d.revision,count(w.id),d.created_at,d.updated_at
FROM ui.dashboards d LEFT JOIN ui.widgets w ON w.tenant_id=d.tenant_id AND w.dashboard_id=d.id
WHERE d.tenant_id=$1 AND (d.owner_user_id=$2 OR EXISTS (
 SELECT 1 FROM ui.grants g WHERE g.tenant_id=d.tenant_id AND g.artifact_type='dashboard' AND g.artifact_id=d.id AND (
  (g.principal_type='tenant' AND g.principal_id=$1) OR (g.principal_type='user' AND g.principal_id=$2) OR
  (g.principal_type='group' AND EXISTS (SELECT 1 FROM ui.group_members m WHERE m.tenant_id=g.tenant_id AND m.group_id=g.principal_id AND m.user_id=$2))
 ))) GROUP BY d.tenant_id,d.id ORDER BY d.updated_at DESC,d.id`, identity.TenantID, identity.UserID)
	if err != nil {
		return nil, fmt.Errorf("list dashboards: %w", err)
	}
	defer rows.Close()
	out := make([]Dashboard, 0)
	for rows.Next() {
		var item Dashboard
		if err = rows.Scan(&item.ID, &item.OwnerUserID, &item.Name, &item.Description, &item.Revision, &item.WidgetCount, &item.CreatedAt, &item.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan dashboard: %w", err)
		}
		access, accessErr := artifactAccess(ctx, s.db, identity, "dashboard", item.ID)
		if accessErr != nil {
			return nil, accessErr
		}
		item.AccessRole, item.CanEdit = access.Role, access.CanEdit
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *DashboardStore) Create(ctx context.Context, identity Identity, id, name, description string) (Dashboard, error) {
	var item Dashboard
	err := s.db.QueryRowContext(ctx, `INSERT INTO ui.dashboards(tenant_id,id,owner_user_id,name,description)
VALUES($1,$2,$3,$4,$5) RETURNING id,name,description,revision,created_at,updated_at`, identity.TenantID, id, identity.UserID, name, description).
		Scan(&item.ID, &item.Name, &item.Description, &item.Revision, &item.CreatedAt, &item.UpdatedAt)
	if err != nil {
		return Dashboard{}, fmt.Errorf("create dashboard: %w", err)
	}
	item.OwnerUserID, item.AccessRole, item.CanEdit = identity.UserID, "owner", true
	return item, nil
}

// CreateWithWidgets publishes the parent's successful bound results atomically.
// Workers never write dashboards. The same layout packer runs once for the batch.
func (s *DashboardStore) CreateWithWidgets(ctx context.Context, identity Identity, name, description string, sources []inChatWidget) (Dashboard, error) {
	if !validTitle(name) || len(sources) == 0 || len(sources) > maxQueryJobs {
		return Dashboard{}, errors.New("invalid dashboard batch")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Dashboard{}, err
	}
	defer tx.Rollback()
	item := Dashboard{ID: randomID("dash_"), Name: name, Description: description, OwnerUserID: identity.UserID, AccessRole: "owner", CanEdit: true}
	err = tx.QueryRowContext(ctx, `INSERT INTO ui.dashboards(tenant_id,id,owner_user_id,name,description)
VALUES($1,$2,$3,$4,$5) RETURNING revision,created_at,updated_at`, identity.TenantID, item.ID, identity.UserID, name, description).Scan(&item.Revision, &item.CreatedAt, &item.UpdatedAt)
	if err != nil {
		return Dashboard{}, err
	}
	widgets := make([]DashboardWidget, 0, len(sources))
	for _, source := range sources {
		widget := DashboardWidget{ID: randomID("panel_"), DashboardID: item.ID, Name: source.Title, Description: source.Description, Component: source.Component, Queries: []widgetQueryBinding{source.Query}}
		widget.Layout.Hint = normalizeLayoutHint("", source.Component.Kind)
		widgets = append(widgets, widget)
	}
	for _, widget := range packDashboardWidgets(widgets) {
		component, _ := json.Marshal(widget.Component)
		queries, _ := json.Marshal(widget.Queries)
		layout, _ := json.Marshal(widget.Layout)
		_, err = tx.ExecContext(ctx, `INSERT INTO ui.widgets(tenant_id,id,dashboard_id,name,description,component,queries,layout)
VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, identity.TenantID, widget.ID, item.ID, widget.Name, widget.Description, string(component), string(queries), string(layout))
		if err != nil {
			return Dashboard{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return Dashboard{}, err
	}
	item.WidgetCount = len(sources)
	return item, nil
}

func (s *DashboardStore) Delete(ctx context.Context, identity Identity, id string, expected int64) error {
	if _, err := requireArtifactEdit(ctx, s.db, identity, "dashboard", id); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var revision int64
	err = tx.QueryRowContext(ctx, `SELECT revision FROM ui.dashboards
WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, id).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrDashboardNotFound
	}
	if err != nil {
		return err
	}
	if revision != expected {
		return ErrDashboardConflict
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM ui.dashboards WHERE tenant_id=$1 AND id=$2`, identity.TenantID, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *DashboardStore) Get(ctx context.Context, identity Identity, id string) (Dashboard, []DashboardWidget, error) {
	access, accessErr := artifactAccess(ctx, s.db, identity, "dashboard", id)
	if errors.Is(accessErr, ErrArtifactNotFound) {
		return Dashboard{}, nil, ErrDashboardNotFound
	}
	if accessErr != nil {
		return Dashboard{}, nil, accessErr
	}
	var dashboard Dashboard
	err := s.db.QueryRowContext(ctx, `SELECT id,owner_user_id,name,description,revision,created_at,updated_at
FROM ui.dashboards WHERE tenant_id=$1 AND id=$2`, identity.TenantID, id).
		Scan(&dashboard.ID, &dashboard.OwnerUserID, &dashboard.Name, &dashboard.Description, &dashboard.Revision, &dashboard.CreatedAt, &dashboard.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Dashboard{}, nil, ErrDashboardNotFound
	}
	if err != nil {
		return Dashboard{}, nil, fmt.Errorf("get dashboard: %w", err)
	}
	dashboard.AccessRole, dashboard.CanEdit = access.Role, access.CanEdit
	widgets, err := s.listWidgets(ctx, identity, id)
	if err != nil {
		return Dashboard{}, nil, err
	}
	dashboard.WidgetCount = len(widgets)
	return dashboard, widgets, nil
}

func (s *DashboardStore) GetWidget(ctx context.Context, identity Identity, widgetID string) (DashboardWidget, error) {
	var item DashboardWidget
	var component, queries, layout []byte
	err := s.db.QueryRowContext(ctx, `SELECT w.id,w.dashboard_id,w.name,w.description,w.component::text,w.queries::text,w.layout::text,w.revision,w.created_at,w.updated_at,w.last_successful_at
FROM ui.widgets w JOIN ui.dashboards d ON d.tenant_id=w.tenant_id AND d.id=w.dashboard_id
WHERE w.tenant_id=$1 AND w.id=$2`, identity.TenantID, widgetID).
		Scan(&item.ID, &item.DashboardID, &item.Name, &item.Description, &component, &queries, &layout, &item.Revision, &item.CreatedAt, &item.UpdatedAt, &item.LastSuccessfulAt)
	if errors.Is(err, sql.ErrNoRows) {
		return DashboardWidget{}, ErrDashboardNotFound
	}
	if err != nil {
		return DashboardWidget{}, fmt.Errorf("get dashboard widget: %w", err)
	}
	if _, accessErr := artifactAccess(ctx, s.db, identity, "dashboard", item.DashboardID); errors.Is(accessErr, ErrArtifactNotFound) {
		return DashboardWidget{}, ErrDashboardNotFound
	} else if accessErr != nil {
		return DashboardWidget{}, accessErr
	}
	if json.Unmarshal(component, &item.Component) != nil || json.Unmarshal(queries, &item.Queries) != nil || json.Unmarshal(layout, &item.Layout) != nil {
		return DashboardWidget{}, errors.New("stored dashboard widget is invalid")
	}
	hydrateLastSuccessfulAt(&item)
	return item, nil
}

func (s *DashboardStore) listWidgets(ctx context.Context, identity Identity, dashboardID string) ([]DashboardWidget, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT w.id,w.dashboard_id,w.name,w.description,w.component::text,w.queries::text,w.layout::text,w.revision,w.created_at,w.updated_at,w.last_successful_at
FROM ui.widgets w
WHERE w.tenant_id=$1 AND w.dashboard_id=$2
ORDER BY COALESCE((w.layout->>'order')::integer,0),w.created_at,w.id`, identity.TenantID, dashboardID)
	if err != nil {
		return nil, fmt.Errorf("list dashboard widgets: %w", err)
	}
	defer rows.Close()
	out := make([]DashboardWidget, 0)
	for rows.Next() {
		var item DashboardWidget
		var component, queries, layout []byte
		if err = rows.Scan(&item.ID, &item.DashboardID, &item.Name, &item.Description, &component, &queries, &layout, &item.Revision, &item.CreatedAt, &item.UpdatedAt, &item.LastSuccessfulAt); err != nil {
			return nil, fmt.Errorf("scan dashboard widget: %w", err)
		}
		if json.Unmarshal(component, &item.Component) != nil || json.Unmarshal(queries, &item.Queries) != nil || json.Unmarshal(layout, &item.Layout) != nil {
			return nil, errors.New("stored dashboard widget is invalid")
		}
		hydrateLastSuccessfulAt(&item)
		out = append(out, item)
	}
	return out, rows.Err()
}

func defaultLayoutHint(kind string) string {
	switch kind {
	case "stat", "gauge":
		return "kpi"
	case "line", "area", "table", "timeline":
		return "full"
	default:
		return "half"
	}
}

func normalizeLayoutHint(hint, kind string) string {
	switch hint {
	case "kpi", "half", "full":
		return hint
	default:
		return defaultLayoutHint(kind)
	}
}

func layoutSize(hint string) (int, int) {
	switch hint {
	case "kpi":
		return 3, 1
	case "full":
		return 12, 3
	default:
		return 6, 2
	}
}

// packDashboardWidgets is the sole placement authority. Callers supply order and
// semantic size hints or bounded grid sizes; coordinates are derived, never supplied.
func packDashboardWidgets(widgets []DashboardWidget) []DashboardWidget {
	occupied := make([][12]bool, 0)
	startRow, startColumn := 0, 0
	for index := range widgets {
		widget := &widgets[index]
		hint := normalizeLayoutHint(widget.Layout.Hint, widget.Component.Kind)
		width, height := widget.Layout.Width, widget.Layout.Height
		if width < 3 || width > 12 || height < 1 || height > 12 {
			width, height = layoutSize(hint)
		}
		row, column := startRow, 0
		for {
			for len(occupied) < row+height {
				occupied = append(occupied, [12]bool{})
			}
			found := false
			for candidate := 0; candidate <= 12-width; candidate++ {
				if row == startRow && candidate < startColumn {
					continue
				}
				free := true
				for y := row; y < row+height && free; y++ {
					for x := candidate; x < candidate+width; x++ {
						if occupied[y][x] {
							free = false
							break
						}
					}
				}
				if free {
					column, found = candidate, true
					break
				}
			}
			if found {
				break
			}
			row++
		}
		for y := row; y < row+height; y++ {
			for x := column; x < column+width; x++ {
				occupied[y][x] = true
			}
		}
		startRow, startColumn = row, column
		widget.Layout = dashboardLayout{Hint: hint, Order: index, Column: column, Row: row, Width: width, Height: height}
	}
	return widgets
}

func (s *DashboardStore) AddWidget(ctx context.Context, identity Identity, dashboardID, id string, source inChatWidget, hint, refreshPolicy string) (DashboardWidget, error) {
	if refreshPolicy != "retained_snapshot" {
		refreshPolicy = "current"
	}
	binding := source.Query
	binding.RefreshPolicy = refreshPolicy
	widget := DashboardWidget{ID: id, DashboardID: dashboardID, Name: source.Title, Description: source.Description, Component: source.Component, Queries: []widgetQueryBinding{binding}}
	if source.Component.Kind == "text" {
		widget.Queries = []widgetQueryBinding{}
	}
	if answeredAt := bindingAnsweredAt(binding); !answeredAt.IsZero() {
		widget.LastSuccessfulAt = &answeredAt
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DashboardWidget{}, err
	}
	defer tx.Rollback()
	if _, err = requireArtifactEdit(ctx, tx, identity, "dashboard", dashboardID); errors.Is(err, ErrArtifactNotFound) {
		return DashboardWidget{}, ErrDashboardNotFound
	} else if err != nil {
		return DashboardWidget{}, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT id FROM ui.dashboards WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, dashboardID).Scan(&dashboardID); err != nil {
		return DashboardWidget{}, ErrDashboardNotFound
	}
	widgets, err := listWidgetsTx(ctx, tx, identity.TenantID, dashboardID)
	if err != nil {
		return DashboardWidget{}, err
	}
	widget.Layout.Hint = normalizeLayoutHint(hint, widget.Component.Kind)
	widgets = packDashboardWidgets(append(widgets, widget))
	widget = widgets[len(widgets)-1]
	component, _ := json.Marshal(widget.Component)
	queries, _ := json.Marshal(widget.Queries)
	layout, _ := json.Marshal(widget.Layout)
	err = tx.QueryRowContext(ctx, `INSERT INTO ui.widgets(tenant_id,id,dashboard_id,name,description,component,queries,layout,last_successful_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING revision,created_at,updated_at`, identity.TenantID, id, dashboardID, widget.Name, widget.Description, string(component), string(queries), string(layout), widget.LastSuccessfulAt).
		Scan(&widget.Revision, &widget.CreatedAt, &widget.UpdatedAt)
	if err != nil {
		return DashboardWidget{}, fmt.Errorf("insert dashboard widget: %w", err)
	}
	if err = persistLayouts(ctx, tx, identity.TenantID, dashboardID, widgets[:len(widgets)-1]); err != nil {
		return DashboardWidget{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE ui.dashboards SET revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND id=$2`, identity.TenantID, dashboardID); err != nil {
		return DashboardWidget{}, err
	}
	if err = tx.Commit(); err != nil {
		return DashboardWidget{}, err
	}
	return widget, nil
}

func (s *DashboardStore) DeleteWidget(ctx context.Context, identity Identity, dashboardID, widgetID string, expected int64) error {
	if _, err := requireArtifactEdit(ctx, s.db, identity, "dashboard", dashboardID); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = tx.QueryRowContext(ctx, `SELECT id FROM ui.dashboards WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, dashboardID).Scan(&dashboardID); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM ui.widgets
WHERE tenant_id=$1 AND dashboard_id=$2 AND id=$3 AND revision=$4`, identity.TenantID, dashboardID, widgetID, expected)
	if err != nil {
		return err
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return ErrDashboardConflict
	}
	widgets, err := listWidgetsTx(ctx, tx, identity.TenantID, dashboardID)
	if err != nil {
		return err
	}
	widgets = packDashboardWidgets(widgets)
	if err = persistLayouts(ctx, tx, identity.TenantID, dashboardID, widgets); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE ui.dashboards SET revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND id=$2`, identity.TenantID, dashboardID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *DashboardStore) MoveWidget(ctx context.Context, identity Identity, dashboardID, widgetID string, expected int64, target int, hint ...string) error {
	change := dashboardLayoutChange{TargetIndex: &target}
	if len(hint) > 0 {
		change.LayoutHint = hint[0]
	}
	return s.ChangeWidgetLayout(ctx, identity, dashboardID, widgetID, expected, change)
}

func (s *DashboardStore) UpdateWidgetComponent(ctx context.Context, identity Identity, widgetID string, expected int64, component widgetComponent) (DashboardWidget, error) {
	current, err := s.GetWidget(ctx, identity, widgetID)
	if err != nil {
		return DashboardWidget{}, err
	}
	if _, err = requireArtifactEdit(ctx, s.db, identity, "dashboard", current.DashboardID); err != nil {
		return DashboardWidget{}, err
	}
	encoded, _ := json.Marshal(component)
	var item DashboardWidget
	var rawComponent, queries, layout []byte
	err = s.db.QueryRowContext(ctx, `UPDATE ui.widgets w SET component=$4,revision=w.revision+1,updated_at=now()
WHERE w.tenant_id=$1 AND w.id=$2 AND w.revision=$3
	RETURNING w.id,w.dashboard_id,w.name,w.description,w.component::text,w.queries::text,w.layout::text,w.revision,w.created_at,w.updated_at,w.last_successful_at`, identity.TenantID, widgetID, expected, string(encoded)).
		Scan(&item.ID, &item.DashboardID, &item.Name, &item.Description, &rawComponent, &queries, &layout, &item.Revision, &item.CreatedAt, &item.UpdatedAt, &item.LastSuccessfulAt)
	if errors.Is(err, sql.ErrNoRows) {
		return DashboardWidget{}, ErrDashboardConflict
	}
	if err != nil {
		return DashboardWidget{}, err
	}
	_ = json.Unmarshal(rawComponent, &item.Component)
	_ = json.Unmarshal(queries, &item.Queries)
	_ = json.Unmarshal(layout, &item.Layout)
	hydrateLastSuccessfulAt(&item)
	return item, nil
}

func (s *DashboardStore) MarkWidgetRefreshSuccess(ctx context.Context, identity Identity, dashboardID, widgetID string, answeredAt time.Time) error {
	if _, err := artifactAccess(ctx, s.db, identity, "dashboard", dashboardID); err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE ui.widgets SET last_successful_at=$4
WHERE tenant_id=$1 AND dashboard_id=$2 AND id=$3`, identity.TenantID, dashboardID, widgetID, answeredAt.UTC())
	if err != nil {
		return err
	}
	count, _ := result.RowsAffected()
	if count != 1 {
		return ErrDashboardNotFound
	}
	return nil
}

func (s *DashboardStore) RecordPlannerRefresh(ctx context.Context, identity Identity, dashboardID string) {
	_ = NewUsageStore(s.db).Record(ctx, identity, "", "planner", ChatUsage{Model: "constructdb-planner", Effort: "default", AutoReason: "dashboard current refresh " + dashboardID, ProviderCalled: true})
}

func listWidgetsTx(ctx context.Context, tx *sql.Tx, tenantID, dashboardID string) ([]DashboardWidget, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,dashboard_id,name,description,component::text,queries::text,layout::text,revision,created_at,updated_at,last_successful_at
FROM ui.widgets WHERE tenant_id=$1 AND dashboard_id=$2 ORDER BY COALESCE((layout->>'order')::integer,0),created_at,id FOR UPDATE`, tenantID, dashboardID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]DashboardWidget, 0)
	for rows.Next() {
		var item DashboardWidget
		var component, queries, layout []byte
		if err = rows.Scan(&item.ID, &item.DashboardID, &item.Name, &item.Description, &component, &queries, &layout, &item.Revision, &item.CreatedAt, &item.UpdatedAt, &item.LastSuccessfulAt); err != nil {
			return nil, err
		}
		if json.Unmarshal(component, &item.Component) != nil || json.Unmarshal(queries, &item.Queries) != nil || json.Unmarshal(layout, &item.Layout) != nil {
			return nil, errors.New("stored dashboard widget is invalid")
		}
		hydrateLastSuccessfulAt(&item)
		items = append(items, item)
	}
	return items, rows.Err()
}

func bindingAnsweredAt(binding widgetQueryBinding) time.Time {
	raw, _ := binding.Provenance["answered_at"].(string)
	if raw == "" {
		return time.Time{}
	}
	answeredAt, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}
	}
	return answeredAt.UTC()
}

func hydrateLastSuccessfulAt(widget *DashboardWidget) {
	if widget.LastSuccessfulAt != nil || len(widget.Queries) == 0 {
		return
	}
	if answeredAt := bindingAnsweredAt(widget.Queries[0]); !answeredAt.IsZero() {
		widget.LastSuccessfulAt = &answeredAt
	}
}

func persistLayouts(ctx context.Context, tx *sql.Tx, tenantID, dashboardID string, widgets []DashboardWidget) error {
	for _, widget := range widgets {
		layout, _ := json.Marshal(widget.Layout)
		if _, err := tx.ExecContext(ctx, `UPDATE ui.widgets SET layout=$4,revision=revision+1,updated_at=now()
WHERE tenant_id=$1 AND dashboard_id=$2 AND id=$3`, tenantID, dashboardID, widget.ID, string(layout)); err != nil {
			return err
		}
	}
	return nil
}

func dashboardMentionCards(dashboards []Dashboard, widgets []DashboardWidget, term string) []map[string]any {
	term = strings.ToLower(strings.TrimSpace(term))
	cards := make([]map[string]any, 0, len(dashboards)+len(widgets))
	for _, dashboard := range dashboards {
		if term == "" || strings.Contains(strings.ToLower(dashboard.Name), term) {
			cards = append(cards, map[string]any{"id": dashboard.ID, "name": dashboard.Name, "kind": "dashboard"})
		}
	}
	for _, widget := range widgets {
		if term == "" || strings.Contains(strings.ToLower(widget.Name), term) {
			cards = append(cards, map[string]any{"id": widget.ID, "name": widget.Name, "kind": "dashboard_widget"})
		}
	}
	sort.SliceStable(cards, func(i, j int) bool { return fmt.Sprint(cards[i]["name"]) < fmt.Sprint(cards[j]["name"]) })
	if len(cards) > 12 {
		cards = cards[:12]
	}
	return cards
}
