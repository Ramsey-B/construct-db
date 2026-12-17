package uihost

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/modelwire"
)

func TestChatSchemaFitsProviderResponseStructureBudget(t *testing.T) {
	// Responses providers echo our schema beside the assistant output. Keep the
	// actual transport's 512-field safety boundary, including that envelope.
	raw, _ := json.Marshal(map[string]any{"text": map[string]any{"format": map[string]any{"schema": chatActionSchema}}, "output": []any{map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "{}"}}}}})
	limits := jsonprofile.DefaultLimits()
	limits.RecordBytes = modelwire.MaxProviderResponseBytes
	limits.Fields = 512
	profile, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "test", CollectionID: "response"}, Slice: "one", Snapshot: "one"}, limits)
	if err := profile.Observe(raw); err != nil {
		t.Fatalf("schema echo exceeds transport safety limits: %v", err)
	}
}

func queryJobsFixture() chatAction {
	return chatAction{Status: "ok", Action: "delegate_tasks", Jobs: []queryJob{
		{Kind: "query_widget", Label: "Alert count", Question: "Count alerts", Widget: chatWidgetRequest{Kind: "stat", Title: "Alert count"}},
		{Kind: "query_widget", Label: "Alert trend", Question: "Alerts by day", Widget: chatWidgetRequest{Kind: "line", Title: "Alert trend"}},
		{Kind: "query_widget", Label: "Alert table", Question: "List alerts", Widget: chatWidgetRequest{Kind: "table", Title: "Alert table"}},
	}}
}

// Real parent planning is tested separately from the deterministic data oracle.
// It proves delegation, binding, persistence and layout, not lake query accuracy.
func TestQueryJobsPostgresParentTurn(t *testing.T) {
	ctx, db, identity := dashboardTestDB(t)
	store := NewChatStore(db)
	t.Cleanup(func() { db.Exec(`DELETE FROM ui.chat_threads WHERE tenant_id=$1`, identity.TenantID) })
	thread, err := store.CreateThread(ctx, identity, randomID("jobs_"), "Parallel dashboard")
	if err != nil {
		t.Fatal(err)
	}
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/collections/search" {
			writeJSON(w, 200, map[string]any{"collections": []any{map[string]any{"collection": "alerts"}}})
			return
		}
		if r.URL.Path != "/v2/questions" {
			t.Errorf("unexpected child tool: %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		var question struct {
			Question string `json:"question"`
		}
		_ = json.NewDecoder(r.Body).Decode(&question)
		q := strings.ToLower(question.Question)
		var answer map[string]any
		if strings.Contains(q, "day") || strings.Contains(q, "trend") || strings.Contains(q, "time") {
			answer = groupedAnswer([]any{"2026-11-17T00:00:00Z", "2026-11-18T00:00:00Z"}, "count")
		} else if strings.Contains(q, "list") || strings.Contains(q, "table") || strings.Contains(q, "all alerts") {
			answer = map[string]any{"status": "answered", "page": map[string]any{"page_complete": true, "records": []any{map[string]any{"id": "alert-1", "raw": map[string]any{"severity": "high"}}}}}
		} else {
			answer = map[string]any{"status": "answered", "result": map[string]any{"complete": true, "count": 17}}
		}
		writeJSON(w, 200, answer)
	})
	modelServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			writeJSON(w, 200, map[string]any{"data": []any{map[string]any{"id": "job-fixture"}}})
			return
		}
		action := queryJobsFixture()
		action.Dashboard.Name = "U15 verification"
		proposal, _ := json.Marshal(action)
		writeJSON(w, 200, map[string]any{"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": string(proposal)}, "finish_reason": "stop"}}, "usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 10}})
	}))
	defer modelServer.Close()
	provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: "llama_cpp", BaseURL: modelServer.URL + "/v1", Model: "job-fixture"})
	if os.Getenv("UI_JOBS_REAL_MODEL") == "1" {
		provider, err = modelwire.FromEnv(os.Getenv)
	}
	if err != nil || provider == nil {
		t.Fatalf("provider unavailable: %v", err)
	}
	server, _ := testServer(t, fakeHealthDB{}, backend)
	server.chatHTTP.Transport = server.proxy.Transport
	server.chatStore, server.dashboardStore, server.chatModel = store, NewDashboardStore(db), NewChatModel(provider)
	body, _ := json.Marshal(map[string]any{"content": "Create a dashboard called U15 verification with exactly three panels: a count of alerts, a line showing alert counts by day, and a table listing all alerts. Use collection alerts. These are three independent results.", "context": map[string]any{"version": "ui-context-v1"}})
	response := httptest.NewRecorder()
	server.createTurn(response, httptest.NewRequest("POST", "/", strings.NewReader(string(body))).WithContext(ctx), identity, thread.ID)
	if strings.Contains(response.Body.String(), `"kind":"error"`) || !strings.Contains(response.Body.String(), "3 of 3 results are ready") {
		t.Fatal(response.Body.String())
	}
	_, messages, err := store.GetThread(ctx, identity, thread.ID)
	if err != nil || len(messages) != 2 {
		t.Fatalf("transcript: %v, %d messages", err, len(messages))
	}
	var widgets []inChatWidget
	if json.Unmarshal(messages[1].Widgets, &widgets) != nil || len(widgets) != 3 {
		t.Fatal("multiple results did not persist")
	}
	var content struct {
		Steps []chatStep `json:"steps"`
	}
	if json.Unmarshal(messages[1].Content, &content) != nil || len(content.Steps) < 5 {
		t.Fatalf("progress did not persist: %s", messages[1].Content)
	}
	var dashboardID string
	if err = db.QueryRowContext(ctx, `SELECT id FROM ui.dashboards WHERE tenant_id=$1`, identity.TenantID).Scan(&dashboardID); err != nil {
		t.Fatal(err)
	}
	_, panels, err := server.dashboardStore.Get(ctx, identity, dashboardID)
	if err != nil || len(panels) != 3 {
		t.Fatalf("dashboard: %v, %d panels", err, len(panels))
	}
	for i, panel := range panels {
		for j := i + 1; j < len(panels); j++ {
			if layoutsOverlap(panel.Layout, panels[j].Layout) {
				t.Fatal("overlapping panels")
			}
		}
	}
	t.Logf("three bound results and five progress steps persisted; three panels packed without overlap (real parent=%t)", os.Getenv("UI_JOBS_REAL_MODEL") == "1")
}

func TestQueryJobsAuthorityAndBudget(t *testing.T) {
	action := queryJobsFixture()
	if reason := validateDelegation(action, "high", nil); reason != "" {
		t.Fatal(reason)
	}
	if validateDelegation(action, "fast", nil) == "" {
		t.Fatal("fast spawned workers")
	}
	if validateDelegation(action, "high", []Skill{{Defaults: SkillDefaults{ToolAllowlist: []string{"delegate_tasks", "render_widget"}}}}) == "" {
		t.Fatal("worker bypassed skill query restriction")
	}
	for _, kind := range []string{"approve_relationship", "put_tags", "delegate_tasks", "approve"} {
		bad := queryJobsFixture()
		bad.Jobs[0].Kind = kind
		if validateJobs(bad) == "" {
			t.Fatalf("child authority admitted: %s", kind)
		}
	}
	action.Jobs = action.Jobs[:1]
	if validateJobs(action) == "" {
		t.Fatal("one result spawned a worker")
	}
	action = queryJobsFixture()
	action.Jobs = append(action.Jobs, action.Jobs...)
	if validateJobs(action) == "" {
		t.Fatal("child cap bypassed")
	}
}

func TestQueryJobsParallelPartialFailureAndProgress(t *testing.T) {
	var calls atomic.Int32
	var lookups atomic.Int32
	ready := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/collections/search" {
			lookups.Add(1)
			writeJSON(w, 200, map[string]any{"collections": []any{map[string]any{"collection": "alerts"}}})
			return
		}
		if r.URL.Path != "/v2/questions" || r.Header.Get("Authorization") != "Bearer caller-token" {
			t.Error("worker used an unapproved endpoint or identity")
			w.WriteHeader(403)
			return
		}
		if calls.Add(1) == 3 {
			close(ready)
		}
		select {
		case <-ready:
		case <-r.Context().Done():
			return
		case <-time.After(3 * time.Second):
			t.Error("jobs did not run concurrently")
			return
		}
		var request map[string]any
		_ = json.NewDecoder(r.Body).Decode(&request)
		if len(request) != 3 || request["scope"] == nil {
			t.Errorf("worker leaked context: %v", request)
		}
		var answer map[string]any
		switch request["question"] {
		case "Count alerts":
			answer = map[string]any{"status": "answered", "result": map[string]any{"complete": true, "count": 17}}
		case "Alerts by day":
			answer = groupedAnswer([]any{"east", "west"}, "count") // Cannot bind a time series.
		default:
			answer = groupedAnswer([]any{"critical", "low"}, "count")
		}
		_ = json.NewEncoder(w).Encode(answer)
	}))
	defer backend.Close()
	endpoint, _ := url.Parse(backend.URL)
	s := &Server{config: Config{ConstructDBURL: endpoint}, chatHTTP: backend.Client()}
	stream := newEventStream(httptest.NewRecorder(), "turn-test")
	action := queryJobsFixture()
	for i := range action.Jobs {
		action.Jobs[i].Collection = "alerts"
	}
	text, _, _ := s.executeQueryJobs(t.Context(), stream, Identity{}, "Bearer caller-token", action)
	if lookups.Load() != 1 {
		t.Fatalf("sibling lookup duplicated: %d", lookups.Load())
	}
	if !strings.Contains(text, "2 of 3") || !strings.Contains(text, "Alert trend") || calls.Load() != 3 {
		t.Fatalf("partial result lost: %s (%d calls)", text, calls.Load())
	}
	var widgets []inChatWidget
	for i, event := range stream.events {
		if event.Sequence != i {
			t.Fatal("non-serialized stream")
		}
		if event.Kind == "widget" {
			widgets = append(widgets, event.Payload.(inChatWidget))
		}
		if event.Kind == "ui_command" {
			t.Fatal("worker navigated")
		}
	}
	if len(widgets) != 2 || widgets[0].ResultID == widgets[1].ResultID || widgets[0].Query.Request["question"] == widgets[1].Query.Request["question"] {
		t.Fatal("independent bindings lost")
	}
	failed := 0
	for _, step := range stream.steps {
		if step.Status == "failed" {
			failed++
		}
		if step.FinishedAt == nil {
			t.Fatal("job not terminal")
		}
	}
	if failed != 1 {
		t.Fatal("missing failure in progress")
	}
}

func TestQueryJobsCancellationReleasesChildren(t *testing.T) {
	started := make(chan struct{}, 4)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer backend.Close()
	endpoint, _ := url.Parse(backend.URL)
	s := &Server{config: Config{ConstructDBURL: endpoint}, chatHTTP: backend.Client()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	stream := newEventStream(httptest.NewRecorder(), "cancel-test")
	go func() { s.executeQueryJobs(ctx, stream, Identity{}, "", queryJobsFixture()); close(done) }()
	for range 3 {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("worker never started")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("children ignored stop")
	}
	for _, step := range stream.steps {
		if step.Status != "cancelled" {
			t.Fatalf("unexpected final state: %+v", step)
		}
	}
}

func TestChatPresentationChoosesProseOrBoundTable(t *testing.T) {
	stream := newEventStream(httptest.NewRecorder(), "presentation")
	text := presentDataAnswer(stream, 200, map[string]any{"status": "answered", "result": map[string]any{"complete": true, "count": 17}}, "count", nil)
	if text != "Matching records: 17." || len(stream.events) != 0 {
		t.Fatal("simple value should be prose")
	}
	text = presentDataAnswer(stream, 200, groupedAnswer([]any{"a", "b"}, "count"), "table", buildWidgetQuestionRequest("Compare records", ""))
	if !strings.Contains(text, "2 rows") || len(stream.events) != 1 || stream.events[0].Kind != "widget" {
		t.Fatal("multirow answer needs functional table")
	}
	answer := map[string]any{"status": "answered", "plan": map[string]any{"output": "alerts"}, "page": map[string]any{"records": []any{}, "next_cursor": "next-page"}}
	widget, err := bindWidget(chatWidgetRequest{Kind: "table"}, "page", answer, buildWidgetQuestionRequest("List alerts", "alerts"))
	if err != nil || widget.Data.PageCollection != "alerts" || widget.Data.NextCursor != "next-page" {
		t.Fatalf("table lost page binding: %v, %+v", err, widget.Data)
	}
}

func TestQueryJobsPostgresAtomicDashboardBatch(t *testing.T) {
	ctx, db, identity := dashboardTestDB(t)
	store := NewDashboardStore(db)
	var sources []inChatWidget
	for _, kind := range []string{"stat", "line", "table"} {
		answer := groupedAnswer([]any{"2026-11-17T00:00:00Z", "2026-11-18T00:00:00Z"}, "count")
		if kind == "stat" {
			answer = map[string]any{"status": "answered", "result": map[string]any{"count": 17, "complete": true}}
		}
		widget, err := bindWidget(chatWidgetRequest{Kind: kind, Title: kind}, "result_"+kind, answer, buildWidgetQuestionRequest(kind, "alerts"))
		if err != nil {
			t.Fatal(err)
		}
		sources = append(sources, widget)
	}
	dashboard, err := store.CreateWithWidgets(ctx, identity, "Parallel investigation", "", sources)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	widgets, err := listWidgetsTx(ctx, tx, identity.TenantID, dashboard.ID)
	if err != nil || len(widgets) != 3 {
		t.Fatalf("batch missing: %v (%d)", err, len(widgets))
	}
	for i, widget := range widgets {
		if widget.Queries[0].Request["question"] != sources[i].Query.Request["question"] {
			t.Fatal("query changed in packing")
		}
		for j := i + 1; j < len(widgets); j++ {
			if layoutsOverlap(widget.Layout, widgets[j].Layout) {
				t.Fatal("panels overlap")
			}
		}
	}
	tx.Rollback()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = store.CreateWithWidgets(cancelled, identity, "Cancelled batch", "", sources); err == nil {
		t.Fatal("cancelled batch persisted")
	}
	var count int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM ui.dashboards WHERE tenant_id=$1`, identity.TenantID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("orphan dashboard: %d, %v", count, err)
	}
}
