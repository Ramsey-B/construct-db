package uihost

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func dashboardTestDB(t *testing.T) (context.Context, *sql.DB, Identity) {
	t.Helper()
	dsn := os.Getenv("UI_DASHBOARD_TEST_DSN")
	if dsn == "" {
		t.Skip("UI_DASHBOARD_TEST_DSN is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(func() { cancel(); db.Close() })
	if err = Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	identity := Identity{TenantID: randomID("dashboard_test_"), UserID: "owner"}
	t.Cleanup(func() {
		for _, table := range []string{"grants", "preferences", "dashboards", "audit_events", "usage_events", "usage_daily"} {
			if _, err := db.Exec(`DELETE FROM ui.`+table+` WHERE tenant_id IN ($1,$2)`, identity.TenantID, identity.TenantID+"_other"); err != nil {
				t.Error(err)
			}
		}
	})
	return ctx, db, identity
}

func TestDashboardHomePostgresIsolationAndConcurrentInitialization(t *testing.T) {
	ctx, db, owner := dashboardTestDB(t)
	store := NewDashboardStore(db)
	homes := make(chan dashboardHome, 6)
	failures := make(chan error, 6)
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); home, err := store.InitializeHome(ctx, owner); homes <- home; failures <- err }()
	}
	wg.Wait()
	close(homes)
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	home, err := store.Home(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	for got := range homes {
		if got != home {
			t.Fatalf("initialization diverged: %+v vs %+v", got, home)
		}
	}
	dashboards, err := store.List(ctx, owner)
	if err != nil || len(dashboards) != 1 {
		t.Fatalf("duplicate starter dashboards: %d %v", len(dashboards), err)
	}
	_, widgets, err := store.Get(ctx, owner, home.DashboardID)
	if err != nil || len(widgets) != 1 || widgets[0].Component.Kind != "text" || len(widgets[0].Queries) != 0 {
		t.Fatalf("starter must contain real text only: %+v %v", widgets, err)
	}
	second, err := store.Create(ctx, owner, randomID("dash_"), "Security", "Team dashboard")
	if err != nil {
		t.Fatal(err)
	}
	updated, err := store.SetHome(ctx, owner, second.ID, home.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.SetHome(ctx, owner, home.DashboardID, home.Revision); !errors.Is(err, ErrDashboardConflict) {
		t.Fatalf("stale preference accepted: %v", err)
	}
	peer := Identity{TenantID: owner.TenantID, UserID: "viewer"}
	if _, err = store.SetHome(ctx, peer, second.ID, 0); !errors.Is(err, ErrArtifactNotFound) {
		t.Fatalf("private dashboard exposed: %v", err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO ui.grants(tenant_id,artifact_type,artifact_id,principal_type,principal_id,role) VALUES($1,'dashboard',$2,'user','viewer','viewer')`, owner.TenantID, second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = store.SetHome(ctx, peer, second.ID, 0); err != nil {
		t.Fatal(err)
	}
	if err = store.Rename(ctx, peer, second.ID, second.Revision, "Stolen", ""); !errors.Is(err, ErrShareDenied) {
		t.Fatalf("viewer mutation allowed: %v", err)
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM ui.grants WHERE tenant_id=$1 AND artifact_id=$2`, owner.TenantID, second.ID); err != nil {
		t.Fatal(err)
	}
	revoked, err := store.Home(ctx, peer)
	if err != nil || revoked.DashboardID != "" {
		t.Fatalf("revoked default leaked: %+v %v", revoked, err)
	}
	fresh, err := store.InitializeHome(ctx, peer)
	if err != nil || fresh.DashboardID == second.ID {
		t.Fatalf("revoked default did not recover: %+v %v", fresh, err)
	}
	other := Identity{TenantID: owner.TenantID + "_other", UserID: owner.UserID}
	if _, err = store.SetHome(ctx, other, second.ID, 0); !errors.Is(err, ErrArtifactNotFound) {
		t.Fatalf("cross-tenant default allowed: %v", err)
	}
	if err = store.Delete(ctx, owner, second.ID, second.Revision); err != nil {
		t.Fatal(err)
	}
	recovered, err := store.InitializeHome(ctx, owner)
	if err != nil || recovered.DashboardID == updated.DashboardID {
		t.Fatalf("deleted default did not recover: %+v %v", recovered, err)
	}
}

func TestDashboardEditorPostgresBoundQueriesTextAndCAS(t *testing.T) {
	ctx, db, owner := dashboardTestDB(t)
	store := NewDashboardStore(db)
	dashboard, err := store.Create(ctx, owner, randomID("dash_"), "Operations", "")
	if err != nil {
		t.Fatal(err)
	}
	server, _ := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
	server.dashboardStore = store
	var calls atomic.Int32
	server.chatHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.Method != "POST" || r.URL.Path != "/v2/questions" {
			t.Errorf("unexpected query %s %s", r.Method, r.URL.Path)
		}
		var request map[string]any
		json.NewDecoder(r.Body).Decode(&request)
		response := httptest.NewRecorder()
		if request["question"] == "list records" {
			scope, _ := json.Marshal(request["scope"])
			if string(scope) != `[{"collection":"alerts"}]` {
				t.Errorf("explicit collection scope lost: %s", scope)
			}
			response.WriteString(`{"status":"answered","plan":{"collection":"alerts"},"page":{"records":[{"id":"a1","raw":"{\"severity\":\"high\"}"}],"page_complete":true,"complete":true}}`)
		} else {
			response.WriteString(`{"status":"answered","result":{"count":4,"complete":true}}`)
		}
		return response.Result(), nil
	})
	send := func(identity Identity, method, route, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, route, strings.NewReader(body)).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		server.dashboardResource(w, r, identity)
		return w
	}
	path := "/ui/dashboards/" + dashboard.ID + "/widgets/"
	text := `{"name":"Runbook","kind":"text","text":"# Notes\n<script>alert(1)</script>","layout_hint":"half"}`
	preview := send(owner, "POST", path+"preview", text)
	if preview.Code != 200 {
		t.Fatal(preview.Code, preview.Body.String())
	}
	_, items, _ := store.Get(ctx, owner, dashboard.ID)
	if len(items) != 0 {
		t.Fatal("preview persisted a panel")
	}
	created := send(owner, "POST", path+"create", text)
	if created.Code != 201 {
		t.Fatal(created.Code, created.Body.String())
	}
	var note dashboardWidgetView
	if err = json.Unmarshal(created.Body.Bytes(), &note); err != nil {
		t.Fatal(err)
	}
	view := server.refreshDashboardWidgetView(ctx, owner, "Bearer test", note.DashboardWidget)
	if calls.Load() != 0 || view.State != "ready" || len(view.Queries) != 0 {
		t.Fatal("text invoked data planner or failed reload")
	}
	table := send(owner, "POST", path+"create", `{"name":"Alerts","kind":"table","question":"list records","collection":"alerts","layout_hint":"full"}`)
	if table.Code != 201 {
		t.Fatal(table.Code, table.Body.String())
	}
	var data dashboardWidgetView
	json.Unmarshal(table.Body.Bytes(), &data)
	if data.Render == nil || len(data.Render.Data.Rows) != 1 || data.Render.Data.PageCollection != "alerts" {
		t.Fatalf("table not bound to actual page: %+v", data)
	}
	_, items, _ = store.Get(ctx, owner, dashboard.ID)
	note.DashboardWidget = items[0]
	editedBody := `{"name":"Runbook updated","kind":"text","text":"Updated instructions","layout_hint":"full","expected_revision":` + jsonNumber(note.Revision) + `}`
	edited := send(owner, "PUT", path+note.ID, editedBody)
	if edited.Code != 200 {
		t.Fatal(edited.Code, edited.Body.String())
	}
	stale := send(owner, "PUT", path+note.ID, editedBody)
	if stale.Code != 409 {
		t.Fatal("stale edit accepted", stale.Code)
	}
	bad := send(owner, "POST", path+"create", `{"name":"Invalid line","kind":"line","question":"count alerts"}`)
	if bad.Code != 422 {
		t.Fatal("incompatible result accepted", bad.Code, bad.Body.String())
	}
	_, items, _ = store.Get(ctx, owner, dashboard.ID)
	if len(items) != 2 {
		t.Fatal("failed bind persisted a panel")
	}
	before := calls.Load()
	definitions := send(owner, "GET", "/ui/dashboards/"+dashboard.ID+"?definitions=true", "")
	if definitions.Code != 200 || calls.Load() != before {
		t.Fatal("definition read invoked model")
	}
	peer := Identity{TenantID: owner.TenantID, UserID: "viewer"}
	db.ExecContext(ctx, `INSERT INTO ui.grants(tenant_id,artifact_type,artifact_id,principal_type,principal_id,role) VALUES($1,'dashboard',$2,'user','viewer','viewer')`, owner.TenantID, dashboard.ID)
	denied := send(peer, "POST", path+"create", `{"name":"No","kind":"stat","question":"count alerts"}`)
	if denied.Code != 403 || calls.Load() != before {
		t.Fatal("viewer invoked editor/model", denied.Code)
	}
	if err = store.MoveWidget(ctx, owner, dashboard.ID, items[1].ID, items[1].Revision, 0, "half"); err != nil {
		t.Fatal(err)
	}
	_, packed, _ := store.Get(ctx, owner, dashboard.ID)
	if packed[0].ID != data.ID || packed[0].Layout.Width != 6 || layoutsOverlap(packed[0].Layout, packed[1].Layout) {
		t.Fatal("resize/reorder broke packing", packed)
	}
	if calls.Load() != before {
		t.Fatal("layout change re-ran data queries")
	}
}

func jsonNumber(value int64) string { raw, _ := json.Marshal(value); return string(raw) }

func TestPanelInputRequiresClosedKindAndCorrectSource(t *testing.T) {
	for _, input := range []dashboardPanelInput{{Name: "x", Kind: "html", Text: "script"}, {Name: "x", Kind: "text", Text: "hello", Question: "count"}, {Name: "x", Kind: "stat", Question: "count", Text: "4"}, {Name: "x", Kind: "table", Question: "list", LayoutHint: "pixels"}, {Name: "x", Kind: "text"}} {
		if validPanelInput(input) {
			t.Fatalf("invalid input accepted: %+v", input)
		}
	}
	for _, input := range []dashboardPanelInput{{Name: "Notes", Kind: "text", Text: "# Hello"}, {Name: "Alerts", Kind: "table", Question: "Show alerts", LayoutHint: "full"}} {
		if !validPanelInput(input) {
			t.Fatalf("valid input rejected: %+v", input)
		}
	}
}
