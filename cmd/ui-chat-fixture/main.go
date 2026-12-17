// Command ui-chat-fixture is a deterministic local qualification provider for
// the U3 Compose gate. It is not a production model backend.
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"time"
)

const modelID = "ui-fixture-agent"

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"object": "list", "data": []any{map[string]any{"id": modelID, "object": "model"}}})
	})
	mux.HandleFunc("POST /v1/chat/completions", complete)
	server := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	log.Printf("U3 qualification model fixture listening on %s", server.Addr)
	log.Fatal(server.ListenAndServe())
}

func complete(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
		ResponseFormat struct {
			Schema struct {
				Properties map[string]any `json:"properties"`
			} `json:"schema"`
		} `json:"response_format"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512*1024))
	if decoder.Decode(&request) != nil || len(request.Messages) == 0 {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	contextJSON := request.Messages[len(request.Messages)-1].Content
	var proposal any
	kind := "planner"
	if _, iconDefaults := request.ResponseFormat.Schema.Properties["icons"]; iconDefaults {
		// Scripted qualification only; production defaults use the configured model.
		kind = "collection_icons"
		var input struct {
			Collections []string `json:"collections"`
		}
		_ = json.Unmarshal([]byte(contextJSON), &input)
		choices := map[string]string{"alerts": "alert", "endpoints": "device", "device_groups": "network", "identities": "users", "customers": "users", "researchers": "user", "assays": "flask", "studies": "document", "instruments": "flask", "shipments": "package", "warehouses": "package", "orders": "document", "intune": "device"}
		icons := make([]string, len(input.Collections))
		for i, name := range input.Collections {
			icons[i] = choices[name]
			if icons[i] == "" {
				icons[i] = "database"
			}
		}
		proposal = map[string]any{"icons": icons}
	} else if _, uiAgent := request.ResponseFormat.Schema.Properties["action"]; uiAgent {
		kind = "ui_agent"
		proposal = uiProposal(contextJSON)
	} else {
		collection := collectionIn(contextJSON)
		output, ok := collectionHandleIn(contextJSON, collection)
		if !ok {
			http.Error(w, "missing request-local collection handle", http.StatusUnprocessableEntity)
			return
		}
		mode, sumField, groupBy := "count", "", []string{}
		lower := strings.ToLower(contextJSON)
		if strings.Contains(lower, "list endpoint records") {
			mode = "records"
		}
		if strings.Contains(lower, "grouped by platform") {
			if handle, found := fieldHandleIn(contextJSON, "platform"); found {
				groupBy = []string{handle}
			}
		}
		if strings.Contains(lower, "grouped by department") {
			if handle, found := fieldHandleIn(contextJSON, "department"); found {
				groupBy = []string{handle}
			}
		}
		if strings.Contains(lower, "grouped by riskscore") {
			if handle, found := fieldHandleIn(contextJSON, "riskScore"); found {
				groupBy = []string{handle}
			}
		}
		if strings.Contains(lower, "sum") && strings.Contains(lower, "riskscore") {
			if handle, found := fieldHandleIn(contextJSON, "riskscore"); found {
				mode, sumField = "sum", handle
			}
		}
		proposal = map[string]any{
			"version": "collection-question-v2",
			"decision": map[string]any{
				"status": "query",
				"plan": map[string]any{
					"version": "join_tree_v1", "relations": []string{}, "output": output,
					"mode": mode, "sum_field": sumField, "group_by": groupBy,
					"predicates": []any{}, "any_of": []any{},
				},
			},
		}
	}
	raw, _ := json.Marshal(proposal)
	log.Printf("qualification proposal kind=%s", kind)
	writeJSON(w, map[string]any{
		"id": "fixture-completion", "object": "chat.completion", "model": modelID,
		"choices": []any{map[string]any{"index": 0, "finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": string(raw)}}},
		"usage":   map[string]int{"prompt_tokens": 37, "completion_tokens": 13, "total_tokens": 50},
	})
}

func uiProposal(contextJSON string) map[string]any {
	var context struct {
		UserMessage string `json:"user_message"`
		Memories    []struct {
			ID    string `json:"id"`
			Label string `json:"label"`
			Body  string `json:"body"`
		} `json:"memories"`
		Skills []struct {
			ID          string `json:"id"`
			Name        string `json:"name"`
			Description string `json:"description"`
			Body        string `json:"body"`
			Defaults    struct {
				DefaultWidgetKind string `json:"default_widget_kind"`
			} `json:"defaults"`
		} `json:"skills"`
		AvailableSkills []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"available_skills"`
		History struct {
			RecentTranscript []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"recent_transcript"`
			State struct {
				Widgets []struct {
					WidgetID string `json:"widget_id"`
				} `json:"widgets"`
			} `json:"thread_state"`
		} `json:"history"`
		UIContext struct {
			SelectedCollectionID string `json:"selected_collection_id"`
			InView               struct {
				Dashboard *struct {
					ID string `json:"id"`
				} `json:"dashboard"`
			} `json:"in_view"`
			Focus struct {
				Kind string `json:"kind"`
				Card *struct {
					ID string `json:"id"`
				} `json:"card"`
			} `json:"focus"`
			LastInChatWidget *struct {
				ID string `json:"id"`
			} `json:"last_in_chat_widget"`
		} `json:"ui_context"`
	}
	_ = json.Unmarshal([]byte(contextJSON), &context)
	lower := strings.ToLower(context.UserMessage)
	collection := context.UIContext.SelectedCollectionID
	if collection == "" {
		collection = "endpoints"
	}
	base := map[string]any{
		"status": "ok", "action": "reply", "reply": "I can read the current catalog screen and ask ConstructDB for exact answers.",
		"collection": "", "question": "", "reason": "", "artifact_id": "", "text": "", "field": "", "tags": []string{},
		"relationship": map[string]any{"left_collection": "", "right_collection": "", "description": "", "pairs": []any{}},
		"memory":       map[string]any{"id": "", "label": "", "body": ""},
		"skill": map[string]any{
			"id": "", "name": "", "description": "", "body": "",
			"defaults": map[string]any{"tool_allowlist": []string{}, "default_widget_kind": "", "default_edge_filter": ""},
		},
		"dashboard": map[string]any{"name": "", "description": "", "dashboard_id": "", "widget_id": "", "layout_hint": "", "refresh_policy": ""},
		"widget": map[string]any{
			"kind": "stat", "title": "", "result_id": "", "encoding": map[string]string{"x": "", "y": "", "color": "", "size": "", "series": "", "value": "", "group": ""},
			"stacked": false, "sort": "", "limit": 0, "inner_radius": 0, "min": nil, "max": nil, "columns": []string{},
		},
	}
	switch {
	case strings.Contains(lower, "create a skill named single-count discipline"):
		base["action"], base["reply"] = "create_skill", ""
		base["skill"] = map[string]any{
			"id": "", "name": "Single-count discipline", "description": "Gauge presentation with explicit relationship authority.",
			"body":     "Prefer gauges for single counts; always confirm relationship writes.",
			"defaults": map[string]any{"tool_allowlist": []string{}, "default_widget_kind": "gauge", "default_edge_filter": ""},
		}
	case strings.Contains(lower, "attach single-count discipline"):
		base["action"], base["reply"] = "attach_skill", ""
		for _, skill := range context.AvailableSkills {
			if strings.EqualFold(skill.Name, "Single-count discipline") {
				base["skill"] = map[string]any{"id": skill.ID, "name": skill.Name, "description": "", "body": "", "defaults": map[string]any{"tool_allowlist": []string{}, "default_widget_kind": "", "default_edge_filter": ""}}
				break
			}
		}
	case strings.Contains(lower, "detach single-count discipline"):
		base["action"], base["reply"] = "detach_skill", ""
		for _, skill := range context.Skills {
			if strings.EqualFold(skill.Name, "Single-count discipline") {
				base["skill"] = map[string]any{"id": skill.ID, "name": skill.Name, "description": "", "body": "", "defaults": map[string]any{"tool_allowlist": []string{}, "default_widget_kind": "", "default_edge_filter": ""}}
				break
			}
		}
	case strings.Contains(lower, "show the endpoint count as a widget"):
		kind := "stat"
		for _, skill := range context.Skills {
			if skill.Defaults.DefaultWidgetKind == "gauge" || strings.Contains(strings.ToLower(skill.Body), "prefer gauges for single counts") {
				kind = "gauge"
				break
			}
		}
		base["action"], base["question"], base["reply"] = "render_widget", "How many endpoints are there?", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = kind, "Endpoint count"
	case strings.Contains(lower, "draft relationship u11-skill-owner"):
		base["action"], base["artifact_id"], base["reply"] = "upsert_relationship", "u11-skill-owner", ""
		base["relationship"] = map[string]any{"left_collection": "endpoints", "right_collection": "identities", "description": "U11 skill authority qualification.", "pairs": []any{map[string]any{"left": "ownerRef", "right": "principalKey", "type": "string"}}}
	case strings.Contains(lower, "approve relationship u11-skill-owner"):
		base["action"], base["artifact_id"], base["reply"] = "approve_relationship", "u11-skill-owner", ""
	case strings.Contains(lower, "suggest a memory"):
		base["action"], base["reply"] = "propose_memory", ""
		base["memory"] = map[string]any{"id": "", "label": "Widget preference", "body": "Prefer stat widgets for single counts."}
	case strings.Contains(lower, "remember that intune"):
		base["action"], base["reply"] = "remember_memory", ""
		base["memory"] = map[string]any{"id": "", "label": "Device collection", "body": "Intune is the device collection."}
	case strings.Contains(lower, "remember this"):
		body := previousUserText(context.History.RecentTranscript)
		if body == "" {
			base["status"], base["reason"], base["reply"] = "abstained", "There is no prior user statement to remember.", ""
		} else {
			base["action"], base["reply"] = "remember_memory", ""
			base["memory"] = map[string]any{"id": "", "label": "Remembered from chat", "body": body}
		}
	case strings.Contains(lower, "forget") && strings.Contains(lower, "intune"):
		base["action"], base["reply"] = "forget_memory", ""
		for _, memory := range context.Memories {
			if strings.Contains(strings.ToLower(memory.Body), "intune") {
				base["memory"] = map[string]any{"id": memory.ID, "label": memory.Label, "body": memory.Body}
				break
			}
		}
	case strings.Contains(lower, "change this to a bar chart"):
		if context.UIContext.Focus.Kind == "dashboard_widget" && context.UIContext.Focus.Card != nil {
			base["action"], base["artifact_id"] = "update_dashboard_widget", context.UIContext.Focus.Card.ID
		} else {
			base["action"] = "render_widget"
			if len(context.History.State.Widgets) > 0 {
				base["artifact_id"] = context.History.State.Widgets[0].WidgetID
			}
		}
		base["reply"] = ""
		base["widget"].(map[string]any)["kind"] = "bar"
	case strings.Contains(lower, "create dashboard u6 operations"):
		base["action"], base["reply"] = "create_dashboard", ""
		base["dashboard"] = map[string]any{"name": "U6 Operations", "description": "U6 qualification dashboard", "dashboard_id": "", "widget_id": "", "layout_hint": "", "refresh_policy": ""}
	case strings.Contains(lower, "pin this") && context.UIContext.InView.Dashboard != nil:
		widgetID := ""
		if context.UIContext.LastInChatWidget != nil {
			widgetID = context.UIContext.LastInChatWidget.ID
		} else if len(context.History.State.Widgets) > 0 {
			widgetID = context.History.State.Widgets[0].WidgetID
		}
		layoutHint := "half"
		if strings.Contains(lower, "kpi") {
			layoutHint = "kpi"
		} else if strings.Contains(lower, "full") || strings.Contains(lower, "main") || strings.Contains(lower, "table") {
			layoutHint = "full"
		}
		base["action"], base["reply"] = "pin_widget", ""
		base["dashboard"] = map[string]any{"name": "", "description": "", "dashboard_id": context.UIContext.InView.Dashboard.ID, "widget_id": widgetID, "layout_hint": layoutHint, "refresh_policy": "current"}
	case strings.Contains(lower, "fabricated result"):
		base["action"], base["reply"] = "render_widget", ""
		base["widget"].(map[string]any)["kind"] = "bar"
		base["widget"].(map[string]any)["result_id"] = "result_fabricated"
	case strings.Contains(lower, "missing column widget"):
		base["action"], base["question"], base["reply"] = "render_widget", "Count endpoint records grouped by platform.", ""
		base["widget"].(map[string]any)["kind"] = "bar"
		base["widget"].(map[string]any)["encoding"].(map[string]string)["x"] = "fabricated_column"
	case strings.Contains(lower, "devices over time") && strings.Contains(lower, "line"):
		base["action"], base["question"], base["reply"] = "render_widget", "How many endpoints are there?", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "line", "Devices over time"
	case strings.Contains(lower, "endpoint count") && strings.Contains(lower, "stat"):
		base["action"], base["question"], base["reply"] = "render_widget", "How many endpoints are there?", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "stat", "Endpoint count"
	case strings.Contains(lower, "recent endpoints") && strings.Contains(lower, "table"):
		base["action"], base["question"], base["reply"] = "render_widget", "List endpoint records.", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "table", "Recent endpoints"
	case strings.Contains(lower, "riskscore") && strings.Contains(lower, "line"):
		base["action"], base["question"], base["reply"] = "render_widget", "Count identities grouped by riskScore.", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "line", "Identity risk score trend"
	case strings.Contains(lower, "riskscore") && strings.Contains(lower, "bar"):
		base["action"], base["question"], base["reply"] = "render_widget", "Sum identity riskScore grouped by department.", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "bar", "Risk score by department"
	case strings.Contains(lower, "platform") && strings.Contains(lower, "pie"):
		base["action"], base["question"], base["reply"] = "render_widget", "Count endpoint records grouped by platform.", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "pie", "Endpoints by platform"
	case strings.Contains(lower, "platform") && strings.Contains(lower, "bar"):
		base["action"], base["question"], base["reply"] = "render_widget", "Count endpoint records grouped by platform.", ""
		base["widget"].(map[string]any)["kind"], base["widget"].(map[string]any)["title"] = "bar", "Endpoints by platform"
	case strings.Contains(lower, "add note u4-chat-note"):
		base["action"], base["collection"], base["artifact_id"], base["text"] = "upsert_description", collection, "u4-chat-note", "Chat-created endpoint meaning."
		base["reply"] = ""
	case strings.Contains(lower, "delete note u4-chat-note"):
		base["action"], base["artifact_id"], base["reply"] = "delete_description", "u4-chat-note", ""
	case strings.Contains(lower, "set tags to security and u4-chat"):
		base["action"], base["collection"], base["tags"], base["reply"] = "put_tags", collection, []string{"security", "u4-chat"}, ""
	case strings.Contains(lower, "clear every tag"):
		base["action"], base["collection"], base["tags"], base["reply"] = "put_tags", collection, []string{}, ""
	case strings.Contains(lower, "draft relationship u4-chat-owner"):
		base["action"], base["artifact_id"], base["reply"] = "upsert_relationship", "u4-chat-owner", ""
		base["relationship"] = map[string]any{"left_collection": "endpoints", "right_collection": "identities", "description": "Chat-created endpoint ownership declaration.", "pairs": []any{map[string]any{"left": "ownerRef", "right": "principalKey", "type": "string"}}}
	case strings.Contains(lower, "approve relationship u4-chat-owner"):
		base["action"], base["artifact_id"], base["reply"] = "approve_relationship", "u4-chat-owner", ""
	case strings.Contains(lower, "revoke relationship u4-chat-owner"):
		base["action"], base["artifact_id"], base["reply"] = "revoke_relationship", "u4-chat-owner", ""
	case strings.Contains(lower, "what am i looking"):
		base["action"] = "describe_context"
		base["reply"] = ""
	case strings.Contains(lower, "what fields") || strings.Contains(lower, "which fields"):
		base["action"] = "list_fields"
		base["reply"] = ""
	case strings.Contains(lower, "open") && strings.Contains(lower, "software"):
		base["action"] = "select_collection"
		base["collection"] = "software"
		base["reply"] = ""
	case strings.Contains(lower, "how many") || strings.Contains(lower, "count"):
		base["action"] = "ask_constructdb"
		base["question"] = context.UserMessage
		base["reply"] = ""
		if strings.Contains(lower, "devices") {
			for _, memory := range context.Memories {
				if strings.Contains(strings.ToLower(memory.Body), "intune") && strings.Contains(strings.ToLower(memory.Body), "device collection") {
					base["collection"] = "intune"
					break
				}
			}
		}
	}
	return base
}

func previousUserText(messages []struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}) string {
	for index := len(messages) - 1; index >= 0; index-- {
		if messages[index].Role != "user" {
			continue
		}
		var text string
		if json.Unmarshal(messages[index].Content, &text) == nil {
			return strings.TrimSpace(text)
		}
	}
	return ""
}

func collectionIn(value string) string {
	for _, collection := range []string{"endpoints", "software", "identities", "intune", "orders", "customers", "assays"} {
		if strings.Contains(value, `"collection":"`+collection+`"`) || strings.Contains(value, `"collection": "`+collection+`"`) {
			return collection
		}
	}
	return "endpoints"
}

func collectionHandleIn(value, collection string) (string, bool) {
	var context struct {
		PlanHandles struct {
			Collections []struct {
				Handle string `json:"handle"`
				ID     string `json:"id"`
			} `json:"collections"`
		} `json:"plan_handles"`
	}
	if json.Unmarshal([]byte(value), &context) != nil {
		return "", false
	}
	for _, candidate := range context.PlanHandles.Collections {
		if candidate.ID == collection && candidate.Handle != "" {
			return candidate.Handle, true
		}
	}
	return "", false
}

func fieldHandleIn(value, pathFragment string) (string, bool) {
	var context struct {
		Collections []struct {
			Fields []struct {
				ID   string `json:"field_id"`
				Path string `json:"path"`
			} `json:"fields"`
		} `json:"collections"`
		QueryMetadata struct {
			Collections []struct {
				Fields []struct {
					ID   string `json:"field_id"`
					Path string `json:"path"`
				} `json:"fields"`
			} `json:"collections"`
			PlanHandles struct {
				Fields []struct {
					Handle string `json:"handle"`
					ID     string `json:"id"`
				} `json:"fields"`
			} `json:"plan_handles"`
		} `json:"query_metadata"`
		PlanHandles struct {
			Fields []struct {
				Handle string `json:"handle"`
				ID     string `json:"id"`
			} `json:"fields"`
		} `json:"plan_handles"`
	}
	if json.Unmarshal([]byte(value), &context) != nil {
		return "", false
	}
	wanted := ""
	collections := context.Collections
	if len(collections) == 0 {
		collections = context.QueryMetadata.Collections
	}
	for _, collection := range collections {
		for _, field := range collection.Fields {
			if strings.Contains(strings.ToLower(field.Path), strings.ToLower(pathFragment)) {
				wanted = field.ID
				break
			}
		}
	}
	handles := context.QueryMetadata.PlanHandles.Fields
	if len(handles) == 0 {
		handles = context.PlanHandles.Fields
	}
	for _, field := range handles {
		if field.ID == wanted && field.Handle != "" {
			return field.Handle, true
		}
	}
	return "", false
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
