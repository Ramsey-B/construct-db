package uihost

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"jsonstorage/internal/modelwire"
)

func loopModel(t *testing.T, replies ...any) *ChatModel {
	t.Helper()
	var mu sync.Mutex
	next := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if next >= len(replies) {
			t.Error("unexpected extra model round")
			w.WriteHeader(500)
			return
		}
		raw, _ := json.Marshal(replies[next])
		next++
		writeJSON(w, 200, map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": string(raw)}}}, "usage": map[string]int{"prompt_tokens": 20, "completion_tokens": 10}})
	}))
	t.Cleanup(server.Close)
	provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: "llama_cpp", BaseURL: server.URL + "/v1", Model: "loop-test"})
	if err != nil {
		t.Fatal(err)
	}
	return NewChatModel(provider)
}
func catalogFixture(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			t.Errorf("worker attempted write %s", r.Method)
			w.WriteHeader(405)
			return
		}
		switch r.URL.Path {
		case "/v2/collections/search":
			writeJSON(w, 200, map[string]any{"collections": []any{map[string]any{"collection": "alerts", "generation": 2}}, "next_collection": "alerts"})
		case "/v2/collections/alerts/fields/search":
			writeJSON(w, 200, map[string]any{"fields": []any{map[string]any{"field_id": "severity-id", "path": "$[\"severity\"]", "types": map[string]int{"string": 96}}}})
		default:
			t.Errorf("unexpected worker endpoint %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}
}
func TestChatLoopInspectThenAnswerAndStop(t *testing.T) {
	s, _ := testServer(t, fakeHealthDB{}, catalogFixture(t))
	s.chatHTTP.Transport = s.proxy.Transport
	s.chatModel = loopModel(t,
		chatAction{Status: "ok", Action: "inspect_catalog", Question: "Find alert fields", ContinueWork: true},
		catalogProposal{Action: "fields", Collection: "alerts"},
		catalogProposal{Action: "finish", Summary: "The alerts collection has a severity field."},
		chatAction{Status: "ok", Action: "reply", Reply: "Use the published severity field for the requested breakdown."},
	)
	stream := newEventStream(httptest.NewRecorder(), "turn")
	ctx, budget := modelwire.WithBudget(t.Context(), modelwire.BudgetLimits{Calls: 6, OutputTokens: 12288, Effort: "default"})
	text, trace := s.runChatLoop(ctx, stream, Identity{}, "thread", "", "Find the field and explain how to group alerts", chatContext{Effort: "default"}, nil, map[string]any{}, nil)
	if !strings.Contains(text, "severity") || len(trace) != 1 || len(budget.Report().Attempts) != 4 {
		t.Fatalf("loop result %s; traces=%d calls=%d", text, len(trace), len(budget.Report().Attempts))
	}
	if len(stream.steps) != 3 {
		t.Fatalf("missing plan/read/review progress: %+v", stream.steps)
	}
}
func TestChatLoopRepeatedActionsAndFastStop(t *testing.T) {
	for _, effort := range []string{"default", "fast"} {
		t.Run(effort, func(t *testing.T) {
			action := chatAction{Status: "ok", Action: "describe_context", ContinueWork: true}
			s := &Server{chatModel: loopModel(t, action, action)}
			stream := newEventStream(httptest.NewRecorder(), "turn")
			text, _ := s.runChatLoop(t.Context(), stream, Identity{}, "thread", "", "Explain workspace", chatContext{Effort: effort}, nil, map[string]any{}, nil)
			if effort == "default" && !strings.Contains(text, "repeated") {
				t.Fatal(text)
			}
			if effort == "fast" && !strings.Contains(text, "work limit") {
				t.Fatal(text)
			}
		})
	}
}
func TestCatalogWorkerDraftHasNoWriteAuthority(t *testing.T) {
	s, _ := testServer(t, fakeHealthDB{}, catalogFixture(t))
	s.chatHTTP.Transport = s.proxy.Transport
	s.chatModel = loopModel(t, catalogProposal{Action: "fields", Collection: "alerts"}, catalogProposal{Action: "draft_description", Collection: "alerts", Field: "severity-id", Text: "Alert severity reported by the source."})
	result := s.runCatalogJob(t.Context(), "", queryJob{Kind: "draft_meaning", Question: "Propose a note for severity"}, nil)
	if result.reason != "" || result.draft == nil {
		t.Fatalf("draft failed: %+v", result)
	}
	var request map[string]any
	_ = json.Unmarshal(result.draft.request, &request)
	if request["expected_revision"] != float64(0) || result.draft.action != "description.create" || !strings.Contains(result.draft.title, "severity") {
		t.Fatal("draft not reviewable and create-only")
	}
	if !strings.Contains(string(result.draft.request), "severity-id") {
		t.Fatal("lost field binding")
	}
}
func TestCatalogWorkerRejectsEscalationAndInventedIDs(t *testing.T) {
	for _, proposal := range []catalogProposal{
		{Action: "approve_relationship"}, {Action: "fields", Collection: "secret"},
		{Action: "next_page", PageID: "invented-page"},
		{Action: "draft_description", Collection: "alerts", Field: "invented-field", Text: "note"},
	} {
		s, _ := testServer(t, fakeHealthDB{}, catalogFixture(t))
		s.chatHTTP.Transport = s.proxy.Transport
		s.chatModel = loopModel(t, proposal)
		result := s.runCatalogJob(t.Context(), "", queryJob{Kind: "draft_meaning", Question: "Research"}, nil)
		if result.reason == "" || result.draft != nil {
			t.Fatalf("authority escaped: %+v", proposal)
		}
	}
}
func TestTurnLedgerQueryCeilingAndUsage(t *testing.T) {
	ledger := &turnLedger{effort: "default"}
	for range 4 {
		if !ledger.reserveQuery() {
			t.Fatal("early cap")
		}
	}
	if ledger.reserveQuery() {
		t.Fatal("query cap bypassed")
	}
	ledger.record(modelwire.BudgetReport{Attempts: []modelwire.UsageAttempt{{Model: "test", PromptTokens: 12, CompletionTokens: 4, Reported: true}, {Model: "test"}}}, "planner")
	entries := ledger.snapshot()
	if len(entries) != 2 || entries[0].PromptTokens != 12 || !strings.Contains(entries[1].AutoReason, "incomplete") {
		t.Fatal(entries)
	}
}
func TestCurrentTurnArtifactLookup(t *testing.T) {
	stream := newEventStream(httptest.NewRecorder(), "t")
	stream.emit("widget", func(e *chatEvent) { e.Payload = inChatWidget{WidgetID: "bound", Title: "Bound table"} })
	widget, err := (&Server{}).findTurnWidget(context.Background(), stream, Identity{}, "t", "bound", "")
	if err != nil || widget.WidgetID != "bound" {
		t.Fatal("cannot use current-turn artifact")
	}
	if _, err = (&Server{}).findTurnWidget(context.Background(), stream, Identity{}, "t", "guessed", ""); err == nil {
		t.Fatal("guessed artifact accepted")
	}
}

func TestAgentDraftsPostgresReviewAndUsage(t *testing.T) {
	ctx, db, identity := dashboardTestDB(t)
	store := NewChatStore(db)
	t.Cleanup(func() { db.Exec(`DELETE FROM ui.chat_threads WHERE tenant_id=$1`, identity.TenantID) })
	thread, err := store.CreateThread(ctx, identity, randomID("drafts_"), "Draft review")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{chatStore: store}
	stream := newEventStream(httptest.NewRecorder(), "turn")
	stream.threadID = thread.ID
	draft := &catalogDraft{action: "description.create", title: "Note for alerts", description: "Source severity label", request: json.RawMessage(`{"expected_revision":0,"scope":{"collections":["alerts"]},"text":"Source severity label"}`)}
	for range 2 {
		if _, err = s.confirmCatalogDraft(ctx, stream, identity, draft); err != nil {
			t.Fatal(err)
		}
	}
	confirmations, err := store.ListConfirmations(ctx, identity, thread.ID)
	if err != nil || len(confirmations) != 2 {
		t.Fatalf("confirmation persistence: %v", err)
	}
	for _, confirmation := range confirmations {
		method, endpoint, _, _, ok := confirmationMutation(confirmation)
		if !ok || method != "PUT" || !strings.HasPrefix(endpoint, "/v2/descriptions/") || confirmation.ExpectedRevision != 0 || confirmation.Status != "pending" {
			t.Fatal("draft authority changed")
		}
	}
	content, _ := json.Marshal(map[string]any{"text": "Two drafts need review.", "confirmations": confirmations})
	usage := ChatUsage{Entries: []ChatUsage{{Model: "parent", Effort: "default", Source: "ui_agent", PromptTokens: 10, CompletionTokens: 5, ProviderCalled: true}, {Model: "planner", Effort: "default", Source: "planner", PromptTokens: 20, CompletionTokens: 7, ProviderCalled: true}}}
	if err = store.SaveTurn(ctx, identity, thread.ID, "Propose two notes", json.RawMessage(`{}`), content, json.RawMessage(`[]`), json.RawMessage(`[]`), usage); err != nil {
		t.Fatal(err)
	}
	total, err := store.ThreadUsage(ctx, identity, thread.ID)
	if err != nil || total.PromptTokens != 30 || total.CompletionTokens != 12 {
		t.Fatalf("parent usage rollup: %+v %v", total, err)
	}
	_, messages, err := store.GetThread(ctx, identity, thread.ID)
	if err != nil || len(messages) != 2 || !strings.Contains(string(messages[1].Content), "confirmations") {
		t.Fatal("review cards lost on reload")
	}
}

func TestCatalogSiblingReadsShareAuthorizedTurn(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	s, _ := testServer(t, fakeHealthDB{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		writeJSON(w, 200, map[string]any{"collections": []any{}})
	}))
	s.chatHTTP.Transport = s.proxy.Transport
	ctx := context.WithValue(t.Context(), turnLedgerKey{}, &turnLedger{effort: "default"})
	var tasks sync.WaitGroup
	for range 4 {
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			_, status, err := s.catalogWorkerPage(ctx, "same-authorized-user", "/v2/collections/search", []byte(`{"limit":12}`))
			if err != nil || status != 200 {
				t.Error("shared lookup failed")
			}
		}()
	}
	tasks.Wait()
	if calls != 1 {
		t.Fatalf("identical sibling reads raced: %d", calls)
	}
	// A separate turn never reuses the first turn's authorization or metadata.
	_, _, _ = s.catalogWorkerPage(context.WithValue(t.Context(), turnLedgerKey{}, &turnLedger{}), "another-user", "/v2/collections/search", []byte(`{"limit":12}`))
	if calls != 2 {
		t.Fatal("catalog cache leaked across turns")
	}
}

func TestCatalogPaginationKeepsOriginalSearchAndCursor(t *testing.T) {
	pages := 0
	s, _ := testServer(t, fakeHealthDB{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/collections/search" {
			writeJSON(w, 200, map[string]any{"collections": []any{map[string]any{"collection": "alerts", "generation": 2}}})
			return
		}
		if r.URL.Path != "/v2/collections/alerts/fields/search" {
			t.Errorf("continuation changed collection: %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		var request map[string]any
		_ = json.NewDecoder(r.Body).Decode(&request)
		if request["text"] != "severity" || request["generation"] != float64(2) {
			t.Errorf("continuation changed search: %+v", request)
		}
		pages++
		if pages == 1 {
			writeJSON(w, 200, map[string]any{"fields": []any{}, "next_path": "$[\"severity.original\"]"})
			return
		}
		if request["after_path"] != "$[\"severity.original\"]" {
			t.Error("host lost exact cursor")
		}
		writeJSON(w, 200, map[string]any{"fields": []any{map[string]any{"field_id": "f", "path": "$[\"severity\"]", "types": map[string]int{"string": 1}}}})
	}))
	s.chatHTTP.Transport = s.proxy.Transport
	s.chatModel = loopModel(t, catalogProposal{Action: "fields", Collection: "alerts", Field: "severity"}, catalogProposal{Action: "next_page", PageID: "page_2", Collection: "ignored", Field: "ignored"}, catalogProposal{Action: "finish", Summary: "Severity is a string field."})
	result := s.runCatalogJob(t.Context(), "", queryJob{Kind: "catalog_survey", Question: "Find severity"}, nil)
	if result.reason != "" || pages != 2 {
		t.Fatalf("continuation failed: %+v", result)
	}
}

func TestCatalogRepeatedReadReturnsFeedbackWithoutAnotherRequest(t *testing.T) {
	reads := 0
	s, _ := testServer(t, fakeHealthDB{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reads++; catalogFixture(t)(w, r) }))
	s.chatHTTP.Transport = s.proxy.Transport
	action := catalogProposal{Action: "fields", Collection: "alerts"}
	s.chatModel = loopModel(t, action, action, catalogProposal{Action: "finish", Summary: "Severity is a string field."})
	result := s.runCatalogJob(t.Context(), "", queryJob{Kind: "catalog_survey", Question: "Inspect"}, nil)
	if result.reason != "" || reads != 2 {
		t.Fatalf("repeat caused extra API read: %d %+v", reads, result)
	}
}
