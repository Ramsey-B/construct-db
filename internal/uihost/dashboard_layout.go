package uihost

import (
	"context"
	"errors"
)

var ErrDashboardLayout = errors.New("invalid dashboard layout")

// Sizes are grid units, never pixels. Placement remains server-owned.
type dashboardLayoutChange struct {
	TargetIndex               *int   `json:"target_index,omitempty"`
	LayoutHint                string `json:"layout_hint,omitempty"`
	Width                     int    `json:"width,omitempty"`
	Height                    int    `json:"height,omitempty"`
	ExpectedDashboardRevision int64  `json:"expected_dashboard_revision,omitempty"`
}

func (c dashboardLayoutChange) valid() bool {
	return (c.TargetIndex == nil || *c.TargetIndex >= 0) && c.ExpectedDashboardRevision >= 0 &&
		(c.LayoutHint == "" || c.LayoutHint == "kpi" || c.LayoutHint == "half" || c.LayoutHint == "full") &&
		(c.Width == 0 || c.Width >= 3 && c.Width <= 12) && (c.Height == 0 || c.Height >= 1 && c.Height <= 12) &&
		!(c.LayoutHint != "" && (c.Width != 0 || c.Height != 0))
}

func changeDashboardLayout(widgets []DashboardWidget, widgetID string, expected int64, change dashboardLayoutChange) ([]DashboardWidget, error) {
	if !change.valid() {
		return nil, ErrDashboardLayout
	}
	from := -1
	for i := range widgets {
		if widgets[i].ID == widgetID && widgets[i].Revision == expected {
			from = i
			break
		}
	}
	if from < 0 {
		return nil, ErrDashboardConflict
	}
	widgets = append([]DashboardWidget(nil), widgets...)
	item := widgets[from]
	if change.LayoutHint != "" {
		item.Layout.Hint = change.LayoutHint
		item.Layout.Width, item.Layout.Height = layoutSize(change.LayoutHint)
	}
	if change.Width != 0 {
		item.Layout.Width = change.Width
	}
	if change.Height != 0 {
		item.Layout.Height = change.Height
	}
	target := from
	if change.TargetIndex != nil {
		target = *change.TargetIndex
	}
	widgets = append(widgets[:from], widgets[from+1:]...)
	if target > len(widgets) {
		target = len(widgets)
	}
	widgets = append(widgets, DashboardWidget{})
	copy(widgets[target+1:], widgets[target:])
	widgets[target] = item
	return packDashboardWidgets(widgets), nil
}

func (s *DashboardStore) ChangeWidgetLayout(ctx context.Context, identity Identity, dashboardID, widgetID string, expected int64, change dashboardLayoutChange) error {
	if !change.valid() {
		return ErrDashboardLayout
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = requireArtifactEdit(ctx, tx, identity, "dashboard", dashboardID); err != nil {
		return err
	}
	var revision int64
	if err = tx.QueryRowContext(ctx, `SELECT revision FROM ui.dashboards WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, dashboardID).Scan(&revision); err != nil {
		return ErrDashboardNotFound
	}
	if change.ExpectedDashboardRevision != 0 && revision != change.ExpectedDashboardRevision {
		return ErrDashboardConflict
	}
	widgets, err := listWidgetsTx(ctx, tx, identity.TenantID, dashboardID)
	if err != nil {
		return err
	}
	widgets, err = changeDashboardLayout(widgets, widgetID, expected, change)
	if err != nil {
		return err
	}
	if err = persistLayouts(ctx, tx, identity.TenantID, dashboardID, widgets); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE ui.dashboards SET revision=revision+1,updated_at=now() WHERE tenant_id=$1 AND id=$2`, identity.TenantID, dashboardID); err != nil {
		return err
	}
	return tx.Commit()
}
