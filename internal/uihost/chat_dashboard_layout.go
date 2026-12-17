package uihost

import (
	"context"
	"fmt"
	"net/http"
)

type dashboardChatPanel struct {
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Kind     string          `json:"kind"`
	Revision int64           `json:"revision"`
	Layout   dashboardLayout `json:"layout"`
}
type dashboardChatLayout struct {
	ID       string               `json:"id"`
	Revision int64                `json:"revision"`
	CanEdit  bool                 `json:"can_edit"`
	Panels   []dashboardChatPanel `json:"panels"`
}

// Capture before inference. Neither the model nor browser supplies revisions.
func (s *Server) chatDashboardLayout(ctx context.Context, identity Identity, screen chatContext) *dashboardChatLayout {
	if s.dashboardStore == nil || screen.InView.Dashboard == nil {
		return nil
	}
	dashboard, widgets, err := s.dashboardStore.Get(ctx, identity, screen.InView.Dashboard.ID)
	if err != nil || len(widgets) > 100 {
		return nil
	}
	snapshot := &dashboardChatLayout{ID: dashboard.ID, Revision: dashboard.Revision, CanEdit: dashboard.CanEdit, Panels: make([]dashboardChatPanel, 0, len(widgets))}
	for _, widget := range widgets {
		snapshot.Panels = append(snapshot.Panels, dashboardChatPanel{ID: widget.ID, Name: widget.Name, Kind: widget.Component.Kind, Revision: widget.Revision, Layout: widget.Layout})
	}
	return snapshot
}

func chatLayoutChange(action chatAction, screen chatContext) (dashboardChatPanel, dashboardLayoutChange, error) {
	snapshot := screen.Layout
	if snapshot == nil || !snapshot.CanEdit {
		return dashboardChatPanel{}, dashboardLayoutChange{}, fmt.Errorf("Open a dashboard you can edit before changing its layout.")
	}
	if action.Dashboard.DashboardID != "" && action.Dashboard.DashboardID != snapshot.ID {
		return dashboardChatPanel{}, dashboardLayoutChange{}, fmt.Errorf("Open the requested dashboard before changing its layout.")
	}
	id := action.Dashboard.WidgetID
	if id == "" {
		id = action.ArtifactID
	}
	if id == "" && screen.Focus.Kind == "dashboard_widget" && screen.Focus.Card != nil {
		id = screen.Focus.Card.ID
	}
	if id == "" && len(snapshot.Panels) == 1 {
		id = snapshot.Panels[0].ID
	}
	var panel dashboardChatPanel
	for _, candidate := range snapshot.Panels {
		if candidate.ID == id {
			panel = candidate
			break
		}
	}
	if panel.ID == "" {
		return panel, dashboardLayoutChange{}, fmt.Errorf("Choose one dashboard panel to move or resize.")
	}
	change := dashboardLayoutChange{LayoutHint: action.Dashboard.LayoutHint, Width: action.Dashboard.Width, Height: action.Dashboard.Height, ExpectedDashboardRevision: snapshot.Revision}
	remaining := make([]dashboardChatPanel, 0, len(snapshot.Panels)-1)
	for _, candidate := range snapshot.Panels {
		if candidate.ID != id {
			remaining = append(remaining, candidate)
		}
	}
	target := 0
	switch action.Dashboard.Placement {
	case "", "keep":
	case "first":
		change.TargetIndex = &target
	case "last":
		target = len(remaining)
		change.TargetIndex = &target
	case "before", "after":
		found := false
		for i, candidate := range remaining {
			if candidate.ID == action.Dashboard.RelativeWidgetID {
				target = i
				found = true
				break
			}
		}
		if !found {
			return panel, change, fmt.Errorf("Choose a different panel on this dashboard as the placement reference.")
		}
		if action.Dashboard.Placement == "after" {
			target++
		}
		change.TargetIndex = &target
	default:
		return panel, change, ErrDashboardLayout
	}
	if !change.valid() || change.TargetIndex == nil && change.LayoutHint == "" && change.Width == 0 && change.Height == 0 {
		return panel, change, ErrDashboardLayout
	}
	return panel, change, nil
}

func (s *Server) executeChatLayout(ctx context.Context, identity Identity, action chatAction, screen chatContext) (string, map[string]any) {
	panel, change, err := chatLayoutChange(action, screen)
	if err != nil {
		return err.Error(), map[string]any{"status": "refused", "reason": err.Error()}
	}
	if s.dashboardStore == nil {
		return "Dashboard persistence is unavailable.", map[string]any{"status": "refused"}
	}
	if err = s.dashboardStore.ChangeWidgetLayout(ctx, identity, screen.Layout.ID, panel.ID, panel.Revision, change); err != nil {
		return "The dashboard changed or is no longer editable. Review its current layout and try again; nothing was overwritten.", map[string]any{"status": "refused", "reason": "dashboard changed or unavailable"}
	}
	s.recordDashboardAudit(ctx, identity, "widget.move", "dashboard_widget", panel.ID, http.StatusNoContent)
	return fmt.Sprintf("Updated the layout of %s.", panel.Name), map[string]any{"status": "updated", "dashboard_id": screen.Layout.ID, "widget_id": panel.ID}
}
