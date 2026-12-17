package uihost

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestChatContextRejectsIdentityAtAnyDepth(t *testing.T) {
	for _, raw := range []string{
		`{"version":"ui-context-v1","tenant_id":"other"}`,
		`{"version":"ui-context-v1","focus":{"card":{"actor":"other"}}}`,
		`{"version":"ui-context-v1","mentions":[{"user_id":"other"}]}`,
	} {
		if !contextContainsIdentity(json.RawMessage(raw)) {
			t.Fatalf("identity context admitted: %s", raw)
		}
	}
	if contextContainsIdentity(json.RawMessage(`{"version":"ui-context-v1","focus":{"card":{"id":"endpoints"}}}`)) {
		t.Fatal("ordinary context rejected")
	}
}

func TestConstructDBAnswersRemainExactAndFailClosed(t *testing.T) {
	answered := formatConstructDBAnswer(200, map[string]any{"status": "answered", "result": map[string]any{"count": float64(4)}})
	if !strings.Contains(answered, `"count":4`) {
		t.Fatalf("exact result missing: %s", answered)
	}
	clarification := formatConstructDBAnswer(200, map[string]any{"status": "abstained", "clarification": "Which collection?"})
	if clarification != "ConstructDB needs clarification: Which collection?" {
		t.Fatalf("clarification changed: %s", clarification)
	}
	if got := formatConstructDBAnswer(503, map[string]any{"message": "provider unavailable"}); got != "ConstructDB could not answer: provider unavailable" {
		t.Fatalf("failure not closed: %s", got)
	}
}

func TestAutoEffortReasonsAreDeterministic(t *testing.T) {
	if effort, _ := chooseEffort("auto", "Open software"); effort != "fast" {
		t.Fatal("navigation did not choose fast effort")
	}
	if effort, _ := chooseEffort("auto", "What fields does this have?"); effort != "high" {
		t.Fatal("schema turn did not choose high effort")
	}
	if effort, reason := chooseEffort("auto", "Build a four-widget dashboard"); effort != "high" || !strings.Contains(reason, "multi-widget") {
		t.Fatal("multi-widget dashboard did not choose high effort with a reason")
	}
	if effort, _ := chooseEffort("auto", "Pin this"); effort != "fast" {
		t.Fatal("pin turn did not stay cheap")
	}
	if effort, reason := chooseEffort("high", "Open software"); effort != "high" || reason != "user selected" {
		t.Fatal("explicit effort was not preserved")
	}
}

func TestHostUsageTurnIsClosedAndDeterministic(t *testing.T) {
	if !isHostUsageTurn("Show this thread's usage") || isHostUsageTurn("show my dashboard") {
		t.Fatal("host-only usage turn classification drifted")
	}
}

func TestChatWriteActionsKeepAuthorityAndConfirmationBoundaries(t *testing.T) {
	approve := chatAction{Status: "ok", Action: "approve_relationship", ArtifactID: "endpoint-owner"}
	if !validChatAction(approve) {
		t.Fatal("valid approval proposal rejected")
	}
	if validChatAction(chatAction{Status: "ok", Action: "approve_relationship"}) {
		t.Fatal("approval without an artifact admitted")
	}
	if got := invalidChatActionReason(chatAction{Status: "ok", Action: "approve_relationship"}); got != "meaning action needs an artifact id" {
		t.Fatalf("invalid action reason is not actionable: %q", got)
	}
	draft := chatAction{Status: "ok", Action: "upsert_relationship", ArtifactID: "endpoint-owner"}
	draft.Relationship.LeftCollection = "endpoints"
	draft.Relationship.RightCollection = "identities"
	draft.Relationship.Pairs = append(draft.Relationship.Pairs, struct {
		Left  string `json:"left"`
		Right string `json:"right"`
		Type  string `json:"type"`
	}{Left: "ownerRef", Right: "principalKey", Type: "string"})
	if !validChatAction(draft) {
		t.Fatal("valid relationship draft rejected")
	}
	confirmation := ChatConfirmation{Action: "relationship.approve", ArtifactID: "endpoint-owner"}
	method, endpoint, action, artifact, ok := confirmationMutation(confirmation)
	if !ok || method != "POST" || endpoint != "/v2/relationships/endpoint-owner/approve" || action != "relationship.approve" || artifact != "relationship" {
		t.Fatalf("unsafe confirmation mapping: %q %q %q %q %v", method, endpoint, action, artifact, ok)
	}
	if _, _, _, _, ok = confirmationMutation(ChatConfirmation{Action: "arbitrary.request", ArtifactID: "x"}); ok {
		t.Fatal("arbitrary confirmation action admitted")
	}
}

func TestChatTagsAreCanonicalBeforeRevisionCheckedWrite(t *testing.T) {
	got := normalizeChatTags([]string{" Security ", "u4-chat", "security", ""})
	if len(got) != 2 || got[0] != "security" || got[1] != "u4-chat" {
		t.Fatalf("tags not canonical: %#v", got)
	}
}

func TestChatInstructionsKeepNonTableColumnsEmpty(t *testing.T) {
	if !strings.Contains(chatInstructions, "Only table widgets use columns; leave columns empty for every other widget kind.") {
		t.Fatal("hosted widget instructions do not prevent irrelevant non-table columns")
	}
}

func TestMemoryActionsRequireBoundedTextOrInjectedID(t *testing.T) {
	remember := chatAction{Status: "ok", Action: "remember_memory"}
	remember.Memory.Body = "Intune is the device collection."
	if !validChatAction(remember) {
		t.Fatal("bounded explicit memory rejected")
	}
	forget := chatAction{Status: "ok", Action: "forget_memory"}
	if validChatAction(forget) {
		t.Fatal("forget without injected memory id admitted")
	}
	forget.Memory.ID = "memory-real"
	if !validChatAction(forget) {
		t.Fatal("forget with injected memory id rejected")
	}
	if !explicitMemoryRequest("Please remember this", "remember") || !explicitMemoryRequest("Forget the Intune memory", "forget") {
		t.Fatal("explicit memory intent was not recognized")
	}
}

func TestSkillActionsRequireClosedContentAndExplicitIntent(t *testing.T) {
	create := chatAction{Status: "ok", Action: "create_skill"}
	create.Skill.Name = "Single-count discipline"
	create.Skill.Body = "Prefer gauges for single counts; always confirm relationship writes."
	create.Skill.Defaults.DefaultWidgetKind = "gauge"
	if !validChatAction(create) {
		t.Fatal("valid skill creation rejected")
	}
	create.Skill.Defaults.ToolAllowlist = []string{"shell"}
	if validChatAction(create) {
		t.Fatal("skill with executable/unknown tool admitted")
	}
	attach := chatAction{Status: "ok", Action: "attach_skill"}
	if validChatAction(attach) {
		t.Fatal("attachment without library id admitted")
	}
	attach.Skill.ID = "skill-real"
	if !validChatAction(attach) {
		t.Fatal("attachment with library id rejected")
	}
	if !explicitSkillRequest("Create a skill from this", "create") || !explicitSkillRequest("Attach this skill", "attach") || !explicitSkillRequest("Detach the skill", "detach") {
		t.Fatal("explicit skill intent was not recognized")
	}
}

func TestDataQuestionsCannotBecomeNavigation(t *testing.T) {
	for _, question := range []string{"How many alerts do we have?", "show me the endpoints", "create a table for the alerts", "How many open orders are there?"} {
		action := guardChatNavigation(chatAction{Status: "ok", Action: "select_collection", Collection: "studies"}, question)
		if action.Action != "ask_constructdb" || action.Question != question || action.Collection != "" {
			t.Fatalf("lost data intent: %#v", action)
		}
	}
	for _, question := range []string{"Open alerts", "Please go to endpoints", "Could you please select orders", "Show me the schema for alerts"} {
		if action := guardChatNavigation(chatAction{Status: "ok", Action: "select_collection", Collection: "alerts"}, question); action.Action != "select_collection" {
			t.Fatalf("explicit navigation blocked: %q", question)
		}
	}
}

func TestDataQueryDoesNotInheritUnrelatedScreenScope(t *testing.T) {
	for _, collection := range []string{"", "alerts"} {
		t.Run("scope_"+collection, func(t *testing.T) {
			server, token := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
			called := false
			server.chatHTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v2/collections/search" {
					response := httptest.NewRecorder()
					response.WriteString(`{"collections":[{"collection":"alerts","generation":1}]}`)
					return response.Result(), nil
				}
				called = true
				if r.Method != "POST" || r.URL.Path != "/v2/questions" || r.Header.Get("Authorization") != "Bearer "+token {
					t.Fatalf("wrong query route: %s %s", r.Method, r.URL.Path)
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				if body["question"] != "How many alerts do we have?" || body["retain_snapshot"] != true {
					t.Fatalf("question changed: %#v", body)
				}
				scope, _ := json.Marshal(body["scope"])
				want := "null"
				if collection != "" {
					want = `[{"collection":"alerts"}]`
				}
				if string(scope) != want {
					t.Fatalf("selected schema leaked into query: %s", scope)
				}
				response := httptest.NewRecorder()
				response.WriteString(`{"status":"answered","result":{"count":4,"complete":true,"snapshot":{"generation":2}}}`)
				return response.Result(), nil
			})
			var screen chatContext
			if err := json.Unmarshal([]byte(`{"in_view":{"schema":{"id":"studies","name":"studies","generation":1}}}`), &screen); err != nil {
				t.Fatal(err)
			}
			stream := newEventStream(httptest.NewRecorder(), "data-intent")
			answer, _, _ := server.executeChatAction(context.Background(), stream, Identity{}, "test", "Bearer "+token, chatAction{Status: "ok", Action: "ask_constructdb", Collection: collection}, screen, "How many alerts do we have?")
			if !called || answer != "Matching records: 4." {
				t.Fatalf("missing exact answer: %q", answer)
			}
			for _, event := range stream.events {
				if event.Kind == "ui_command" {
					t.Fatal("data question navigated the screen")
				}
			}
		})
	}
}
