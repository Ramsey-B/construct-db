package uihost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/modelwire"
)

func TestChatHistoryBudgetAndExactWidgetReferences(t *testing.T) {
	state := threadState{}
	for i := 0; i < 200; i++ {
		text, _ := json.Marshal(strings.Repeat("User intent ", 300))
		widgets := []threadWidgetRef{{WidgetID: fmt.Sprint(i), BindingRef: fmt.Sprint(i), Kind: "table", Title: "Recent table"}}
		if i == 80 {
			widgets[0].Kind = "line"
			widgets[0].Title = "Earlier device trend"
		}
		state = foldState(state, []foldMessage{{Role: "user", Content: text, Widgets: widgets}})
	}
	h := boundChatHistory(chatHistory{State: state}, "Pin that line chart")
	raw, _ := json.Marshal(h)
	if len(raw) > chatHistoryBytes || len(h.State.Widgets) > 16 || h.State.Widgets[0].WidgetID != "80" || h.State.Widgets[0].BindingRef != "80" {
		t.Fatal("budget/identity", len(raw), h.State.Widgets)
	}
	if len(state.IntentExcerpts) != 8 || state.OmittedWidgets != 72 {
		t.Fatal(state.OmittedWidgets, len(state.IntentExcerpts))
	}
}

func TestChatCompactionPostgresLongThreadPinApprovalForkAndCancellation(t *testing.T) {
	ctx, db, owner := dashboardTestDB(t)
	store := NewChatStore(db)
	t.Cleanup(func() { db.Exec(`DELETE FROM ui.chat_threads WHERE tenant_id=$1`, owner.TenantID) })
	thread, err := store.CreateThread(ctx, owner, randomID("compact_"), "Long investigation")
	if err != nil {
		t.Fatal(err)
	}
	widget, err := bindWidget(chatWidgetRequest{Kind: "line", Title: "Device trend", Encoding: map[string]string{}}, "result_old_line", groupedAnswer([]any{"2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z"}, "count"), buildWidgetQuestionRequest("Devices over time", "devices"))
	if err != nil {
		t.Fatal(err)
	}
	rawWidgets, _ := json.Marshal([]inChatWidget{widget})
	save := func(text string, widgets json.RawMessage) {
		t.Helper()
		err := store.SaveTurn(ctx, owner, thread.ID, text, json.RawMessage(`{"version":"ui-context-v1","selected_collection_id":"devices"}`), json.RawMessage(`{"text":"Recorded"}`), json.RawMessage(`[{"tool":"ask_constructdb","response":{"rows":["PRIVATE_RESULT_PAYLOAD_MUST_NOT_ENTER_PROMPT"]}}]`), widgets, ChatUsage{})
		if err != nil {
			t.Fatal(err)
		}
	}
	save("Use devices for this investigation. Show the device trend.", rawWidgets)
	pending := ChatConfirmation{ID: "pending", Action: "relationship.approve", ArtifactID: "device-owner", ExpectedRevision: 7, Request: json.RawMessage(`{"expected_revision":7}`), Title: "Approve device owner", Status: "pending"}
	if err = store.CreateConfirmation(ctx, owner, thread.ID, pending); err != nil {
		t.Fatal(err)
	}
	// Frozen acceptance: 96 additional turns, exceeding both the old tail and U14 byte budget.
	for i := 0; i < 96; i++ {
		save(fmt.Sprintf("Discussion %d: %s", i, strings.Repeat("investigation detail ", 80)), nil)
	}
	if _, err = db.ExecContext(ctx, `UPDATE ui.chat_messages SET tool_trace='null'::jsonb WHERE tenant_id=$1 AND thread_id=$2 AND id=(SELECT max(id) FROM ui.chat_messages WHERE tenant_id=$1 AND thread_id=$2)`, owner.TenantID, thread.ID); err != nil {
		t.Fatal(err)
	}
	history, err := store.PromptHistory(ctx, owner, thread.ID, "Pin that line chart")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(history)
	if len(raw) > chatHistoryBytes || history.State.Messages != 186 || len(history.Tail) != 8 || len(history.State.Widgets) != 1 || history.State.Widgets[0].WidgetID != widget.WidgetID || strings.Contains(string(raw), "PRIVATE_RESULT_PAYLOAD") {
		t.Fatal("history", len(raw), history.State.Messages, history.State.Widgets)
	}
	if len(history.Pending) != 1 || history.Pending[0].ExpectedRevision != 7 {
		t.Fatal(history.Pending)
	}
	_, messages, err := store.GetThread(ctx, owner, thread.ID)
	if err != nil || len(messages) != 194 {
		t.Fatal("transcript lost", len(messages), err)
	}
	sameComponent := func(a, b widgetComponent) bool {
		x, _ := json.Marshal(a)
		y, _ := json.Marshal(b)
		return string(x) == string(y)
	}
	exact, err := store.FindWidget(ctx, owner, thread.ID, widget.WidgetID, "")
	if err != nil || !sameComponent(exact.Component, widget.Component) {
		t.Fatal("definition lost", err)
	}
	wantQuery, _ := json.Marshal(widget.Query)
	gotQuery, _ := json.Marshal(exact.Query)
	if string(wantQuery) != string(gotQuery) {
		t.Fatal("query binding changed")
	}
	if _, err = store.PromptHistory(ctx, Identity{TenantID: owner.TenantID, UserID: "stranger"}, thread.ID, "pin"); err == nil {
		t.Fatal("unauthorized history")
	}
	if _, err = store.FindWidget(ctx, Identity{TenantID: owner.TenantID + "_other", UserID: owner.UserID}, thread.ID, widget.WidgetID, ""); err == nil {
		t.Fatal("cross tenant binding")
	}
	dashboard, err := NewDashboardStore(db).Create(ctx, owner, randomID("dash_"), "Compacted chart", "")
	if err != nil {
		t.Fatal(err)
	}
	// Scripted model verifies the actual prompt and picks the durable reference.
	calls := 0
	providerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			writeJSON(w, 200, map[string]any{"data": []any{map[string]any{"id": "compaction-test"}}})
			return
		}
		calls++
		var request struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		json.NewDecoder(r.Body).Decode(&request)
		var prompt struct {
			History chatHistory `json:"history"`
		}
		for _, m := range request.Messages {
			if strings.Contains(m.Content, `"user_message"`) {
				if json.Unmarshal([]byte(m.Content), &prompt) != nil {
					t.Error("invalid prompt")
				}
			}
		}
		if len(prompt.History.State.Widgets) != 1 || prompt.History.State.Widgets[0].WidgetID != widget.WidgetID {
			t.Error("compacted widget not supplied to model")
		}
		action := chatAction{Status: "ok", Action: "pin_widget"}
		action.Dashboard.WidgetID = widget.WidgetID
		action.Dashboard.DashboardID = dashboard.ID
		action.Dashboard.LayoutHint = "full"
		proposal, _ := json.Marshal(action)
		writeJSON(w, 200, map[string]any{"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": string(proposal)}, "finish_reason": "stop"}}, "usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 10}})
	}))
	defer providerServer.Close()
	provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: "llama_cpp", BaseURL: providerServer.URL + "/v1", Model: "compaction-test"})
	if os.Getenv("UI_COMPACTION_REAL_MODEL") == "1" {
		provider, err = modelwire.FromEnv(os.Getenv)
	}
	if err != nil {
		t.Fatal(err)
	}
	server, _ := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
	server.chatStore = store
	server.dashboardStore = NewDashboardStore(db)
	server.chatModel = NewChatModel(provider)
	body, _ := json.Marshal(map[string]any{"content": "Pin that line chart", "context": map[string]any{"version": "ui-context-v1", "in_view": map[string]any{"dashboard": map[string]string{"id": dashboard.ID, "name": dashboard.Name}}}})
	response := httptest.NewRecorder()
	server.createTurn(response, httptest.NewRequest("POST", "/", strings.NewReader(string(body))).WithContext(ctx), owner, thread.ID)
	if strings.Contains(response.Body.String(), `"kind":"error"`) || !strings.Contains(response.Body.String(), "Pinned Device trend") || (os.Getenv("UI_COMPACTION_REAL_MODEL") != "1" && calls != 1) {
		t.Fatal(response.Body.String(), calls)
	}
	_, panels, err := server.dashboardStore.Get(ctx, owner, dashboard.ID)
	if err != nil || len(panels) != 1 || !sameComponent(panels[0].Component, widget.Component) {
		t.Fatal("pin lost exact encoding", panels, err)
	}
	pinnedQuery, _ := json.Marshal(panels[0].Queries[0])
	if string(pinnedQuery) != string(wantQuery) {
		t.Fatal("pin guessed query")
	}
	// A second approve proposal cannot silently refresh the stored CAS revision.
	action := chatAction{Action: "approve_relationship", ArtifactID: pending.ArtifactID}
	_, _, card := server.executeChatAction(ctx, newEventStream(httptest.NewRecorder(), "approval"), owner, thread.ID, "", action, chatContext{}, "approve")
	if card == nil || card.ID != pending.ID || card.ExpectedRevision != 7 {
		t.Fatal("approval rebound", card)
	}
	upstreamCalls := 0
	server.chatHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		upstreamCalls++
		var body map[string]int
		json.NewDecoder(r.Body).Decode(&body)
		if body["expected_revision"] != 7 {
			t.Error("changed expected revision")
		}
		w := httptest.NewRecorder()
		writeError(w, 409, "revision_conflict", "Changed elsewhere")
		return w.Result(), nil
	})
	response = httptest.NewRecorder()
	server.resolveTurnConfirmation(response, httptest.NewRequest("POST", "/", strings.NewReader(`{"decision":"confirm"}`)).WithContext(ctx), owner, thread.ID, pending.ID)
	if response.Code != 409 || upstreamCalls != 1 {
		t.Fatal("stale compacted approval", response.Code, response.Body.String(), upstreamCalls)
	}
	// Fork snapshots references but never transfers approval authority.
	fork, err := store.ForkThread(ctx, owner, thread.ID, randomID("fork_"), "")
	if err != nil {
		t.Fatal(err)
	}
	forkHistory, err := store.PromptHistory(ctx, owner, fork.ID, "line chart")
	if err != nil || len(forkHistory.Pending) != 0 || len(forkHistory.State.Widgets) != 1 {
		t.Fatal("fork", forkHistory, err)
	}
	if _, err = store.FindWidget(ctx, owner, fork.ID, widget.WidgetID, ""); err != nil {
		t.Fatal(err)
	}
	before := forkHistory.State.Messages
	save("Later original message", nil)
	forkHistory, err = store.PromptHistory(ctx, owner, fork.ID, "line chart")
	if err != nil || forkHistory.State.Messages != before {
		t.Fatal("fork followed source")
	}
	// Cancel a fold while it waits for the thread lock; committed state stays intact.
	var oldState string
	var checkpoint int64
	if err = db.QueryRowContext(ctx, `SELECT state::text,compacted_through FROM ui.thread_state WHERE tenant_id=$1 AND thread_id=$2`, owner.TenantID, thread.ID).Scan(&oldState, &checkpoint); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, `SELECT id FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, owner.TenantID, thread.ID); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	err = store.CompactThread(cancelCtx, owner, thread.ID)
	cancel()
	fallback, fallbackErr := store.PromptHistory(ctx, owner, thread.ID, "line chart")
	tx.Rollback()
	if fallbackErr != nil || !fallback.Delayed || len(fallback.Tail) != 8 || len(fallback.State.Widgets) == 0 {
		t.Fatal("fold timeout did not retain usable context", fallbackErr, fallback)
	}
	if err == nil {
		t.Fatal("blocked fold ignored cancellation")
	}
	var afterState string
	var afterCheckpoint int64
	db.QueryRowContext(ctx, `SELECT state::text,compacted_through FROM ui.thread_state WHERE tenant_id=$1 AND thread_id=$2`, owner.TenantID, thread.ID).Scan(&afterState, &afterCheckpoint)
	if oldState != afterState || checkpoint != afterCheckpoint {
		t.Fatal("partial checkpoint")
	}
	var count, tokens, providerCalls int
	err = db.QueryRowContext(ctx, `SELECT count(*),COALESCE(sum(prompt_tokens+completion_tokens),0),count(*) FILTER (WHERE provider_called) FROM ui.usage_events WHERE tenant_id=$1 AND source='compaction'`, owner.TenantID).Scan(&count, &tokens, &providerCalls)
	if err != nil || count == 0 || tokens != 0 || providerCalls != 0 {
		t.Fatal("compaction metering", count, tokens, providerCalls, err)
	}
	if _, err = store.FindWidget(ctx, owner, thread.ID, "fabricated", ""); !errors.Is(err, errWidgetResultNotFound) {
		t.Fatal(err)
	}
	t.Logf("real_model=%t; 97 historical turns; %d-byte prompt history; exact line pin; stale approval 409; fork isolation; canceled fold rollback; %d zero-token compaction events", os.Getenv("UI_COMPACTION_REAL_MODEL") == "1", len(raw), count)
}

func TestCompactedPinTargetUsesOnlyExplicitArtifactAndOpenDashboard(t *testing.T) {
	var screen chatContext
	json.Unmarshal([]byte(`{"in_view":{"dashboard":{"id":"open-dashboard"}}}`), &screen)
	action := resolveChatPinTarget(chatAction{Status: "ok", Action: "pin_widget", ArtifactID: "exact-widget"}, screen)
	if action.Dashboard.WidgetID != "exact-widget" || action.Dashboard.DashboardID != "open-dashboard" || !validChatAction(action) {
		t.Fatal(action)
	}
	action = resolveChatPinTarget(chatAction{Status: "ok", Action: "pin_widget"}, screen)
	if validChatAction(action) {
		t.Fatal("missing widget was guessed")
	}
}
