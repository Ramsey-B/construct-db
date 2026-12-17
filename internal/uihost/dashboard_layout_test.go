package uihost

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDashboardLayoutSizesSurviveReorderAndPacking(t *testing.T) {
	widgets := packDashboardWidgets([]DashboardWidget{
		{ID: "a", Revision: 1, Layout: dashboardLayout{Hint: "half"}},
		{ID: "b", Revision: 1, Layout: dashboardLayout{Hint: "full"}},
		{ID: "c", Revision: 1, Layout: dashboardLayout{Hint: "kpi"}},
	})
	changed, err := changeDashboardLayout(widgets, "b", 1, dashboardLayoutChange{Width: 8, Height: 4})
	if err != nil {
		t.Fatal(err)
	}
	if changed[1].Layout.Width != 8 || changed[1].Layout.Height != 4 {
		t.Fatal(changed)
	}
	target := 0
	changed, err = changeDashboardLayout(changed, "b", 1, dashboardLayoutChange{TargetIndex: &target})
	if err != nil || changed[0].ID != "b" || changed[0].Layout.Width != 8 || changed[0].Layout.Height != 4 {
		t.Fatal(changed, err)
	}
	for i, panel := range changed {
		if i > 0 && (panel.Layout.Row < changed[i-1].Layout.Row || panel.Layout.Row == changed[i-1].Layout.Row && panel.Layout.Column < changed[i-1].Layout.Column) {
			t.Fatal("visual order differs from requested order", changed)
		}
		for j := i + 1; j < len(changed); j++ {
			if layoutsOverlap(panel.Layout, changed[j].Layout) {
				t.Fatal("overlap", changed)
			}
		}
	}
	if widgets[1].Layout.Width != 12 {
		t.Fatal("mutated input")
	}
	preset, err := changeDashboardLayout(changed, "b", 1, dashboardLayoutChange{LayoutHint: "half"})
	if err != nil || preset[0].Layout.Width != 6 || preset[0].Layout.Height != 2 {
		t.Fatal(preset, err)
	}
	for _, invalid := range []dashboardLayoutChange{{Width: 2}, {Width: 13}, {Height: 13}, {Height: -1}, {Width: 6, LayoutHint: "half"}} {
		if _, err := changeDashboardLayout(widgets, "b", 1, invalid); !errors.Is(err, ErrDashboardLayout) {
			t.Fatal("accepted invalid layout", invalid, err)
		}
	}
	if _, err := changeDashboardLayout(widgets, "a", 2, dashboardLayoutChange{Width: 4}); !errors.Is(err, ErrDashboardConflict) {
		t.Fatal(err)
	}
}

func TestChatLayoutResolvesRelativePlacementAndRefusesUnknownTargets(t *testing.T) {
	screen := chatContext{Layout: &dashboardChatLayout{ID: "dash", Revision: 7, CanEdit: true, Panels: []dashboardChatPanel{{ID: "a", Revision: 1}, {ID: "b", Revision: 2}, {ID: "c", Revision: 3}}}}
	var action chatAction
	action.Dashboard.WidgetID = "a"
	action.Dashboard.Placement = "after"
	action.Dashboard.RelativeWidgetID = "c"
	action.Dashboard.Width = 6
	panel, change, err := chatLayoutChange(action, screen)
	if err != nil || panel.ID != "a" || *change.TargetIndex != 2 || change.ExpectedDashboardRevision != 7 || change.Height != 0 {
		t.Fatal(panel, change, err)
	}
	action.Dashboard.RelativeWidgetID = "missing"
	if _, _, err = chatLayoutChange(action, screen); err == nil {
		t.Fatal("unknown reference accepted")
	}
	action.Dashboard.Placement = "keep"
	action.Dashboard.WidgetID = ""
	if _, _, err = chatLayoutChange(action, screen); err == nil {
		t.Fatal("ambiguous implicit target accepted")
	}
	action.Dashboard.WidgetID = "b"
	screen.Layout.CanEdit = false
	if _, _, err = chatLayoutChange(action, screen); err == nil {
		t.Fatal("viewer allowed")
	}
	var forged chatContext
	if err = json.Unmarshal([]byte(`{"Layout":{"id":"dash","can_edit":true},"layout":{"id":"dash","can_edit":true}}`), &forged); err != nil || forged.Layout != nil {
		t.Fatal("client supplied authoritative snapshot")
	}
}

func TestDashboardLayoutPostgresChatHTTPParityAndConflict(t *testing.T) {
	ctx, db, owner := dashboardTestDB(t)
	store := NewDashboardStore(db)
	dashboard, err := store.Create(ctx, owner, randomID("layout_"), "Layout test", "")
	if err != nil {
		t.Fatal(err)
	}
	source := inChatWidget{Title: "Notes", Component: widgetComponent{Kind: "text", Text: "Keep this text", Encoding: map[string]string{}}}
	for _, id := range []string{"a", "b", "c"} {
		if _, err = store.AddWidget(ctx, owner, dashboard.ID, id, source, "half", "current"); err != nil {
			t.Fatal(err)
		}
	}
	server, _ := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
	server.dashboardStore = store
	server.chatHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Error("layout queried data", r.URL.Path)
		return nil, errors.New("unexpected data query")
	})
	screen := chatContext{}
	// Use the normal browser context shape; capture verified definitions before inference.
	raw, _ := json.Marshal(map[string]any{"in_view": map[string]any{"dashboard": map[string]string{"id": dashboard.ID}}})
	json.Unmarshal(raw, &screen)
	screen.Layout = server.chatDashboardLayout(ctx, owner, screen)
	var action chatAction
	action.Dashboard.WidgetID = "c"
	action.Dashboard.Placement = "before"
	action.Dashboard.RelativeWidgetID = "a"
	action.Dashboard.Width = 8
	action.Dashboard.Height = 4
	_, payload := server.executeChatLayout(ctx, owner, action, screen)
	if payload["status"] != "updated" {
		t.Fatal(payload)
	}
	_, payload = server.executeChatLayout(ctx, owner, action, screen)
	if payload["status"] != "refused" {
		t.Fatal("stale chat overwrote a layout", payload)
	}
	current, widgets, err := store.Get(ctx, owner, dashboard.ID)
	if err != nil || widgets[0].ID != "c" || widgets[0].Layout.Width != 8 || widgets[0].Layout.Height != 4 {
		t.Fatal(widgets, err)
	}
	request := map[string]any{"expected_revision": widgets[0].Revision, "expected_dashboard_revision": current.Revision, "height": 5}
	body, _ := json.Marshal(request)
	call := func(identity Identity, body []byte) *httptest.ResponseRecorder {
		r := httptest.NewRequest("PATCH", "/", strings.NewReader(string(body))).WithContext(ctx)
		w := httptest.NewRecorder()
		server.dashboardWidgetResource(w, r, identity, dashboard.ID, "c")
		return w
	}
	if w := call(owner, body); w.Code != 204 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := call(owner, body); w.Code != 409 {
		t.Fatal("stale UI update", w.Code, w.Body.String())
	}
	if w := call(Identity{TenantID: owner.TenantID, UserID: "viewer"}, body); w.Code == 204 {
		t.Fatal("non-editor changed layout")
	}
	if w := call(Identity{TenantID: owner.TenantID + "_other", UserID: owner.UserID}, body); w.Code == 204 {
		t.Fatal("cross-tenant layout changed")
	}
	_, widgets, _ = store.Get(ctx, owner, dashboard.ID)
	if widgets[0].Layout.Height != 5 || widgets[0].Layout.Width != 8 || widgets[0].Component.Text != "Keep this text" {
		t.Fatal("size or content lost", widgets)
	}
	// Editing text with its existing preset must not erase a manually sized panel.
	if _, err = store.EditWidget(ctx, owner, dashboard.ID, "c", widgets[0].Revision, source, "half"); err != nil {
		t.Fatal(err)
	}
	_, widgets, _ = store.Get(ctx, owner, dashboard.ID)
	if widgets[0].Layout.Width != 8 || widgets[0].Layout.Height != 5 {
		t.Fatal("editor lost custom size", widgets)
	}
}
