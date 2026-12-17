package uihost

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const maxQueryJobs = 4

// The existing ConstructDB planner is the query subagent. This brief has no
// transcript, mutation tools, approval capability or credentials from the model.
type queryJob struct {
	Context    map[string]any    `json:"-"`
	Kind       string            `json:"kind"`
	Label      string            `json:"label"`
	Question   string            `json:"question"`
	Collection string            `json:"collection"`
	Widget     chatWidgetRequest `json:"widget"`
}
type queryJobResult struct {
	index    int
	summary  string
	cards    []map[string]any
	draft    *catalogDraft
	progress string
	widget   *inChatWidget
	reason   string
}

func validateJobs(action chatAction) string {
	if len(action.Jobs) < 2 || len(action.Jobs) > maxQueryJobs {
		return "Parallel work needs two to four independent results."
	}
	if action.Dashboard.DashboardID != "" {
		return "Return results in chat or name a new dashboard; pinning to an existing dashboard is a separate action."
	}
	if action.Dashboard.Name != "" && !validTitle(action.Dashboard.Name) {
		return "The new dashboard needs a valid name."
	}
	seen := map[string]bool{}
	for _, job := range action.Jobs {
		if job.Kind != "query_widget" && job.Kind != "catalog_survey" && job.Kind != "draft_meaning" {
			return "Unsupported worker kind."
		}
		if strings.TrimSpace(job.Label) == "" || len(job.Label) > 400 || strings.TrimSpace(job.Question) == "" || len(job.Question) > 4096 || len(job.Collection) > 512 {
			return "Each job needs a short label and a bounded question."
		}
		if job.Kind == "query_widget" && (!widgetKinds[job.Widget.Kind] || job.Widget.ResultID != "" || len(job.Widget.Encoding) != 0 || len(job.Widget.Columns) != 0) {
			return "Each job needs a supported visualization for a new query."
		}
		key := job.Kind + "\x00" + job.Question + "\x00" + job.Collection
		if seen[key] {
			return "Duplicate questions do not need separate workers."
		}
		seen[key] = true
	}
	return ""
}

func validateDelegation(action chatAction, effort string, skills []Skill) string {
	if reason := validateJobs(action); reason != "" {
		return reason
	}
	if effort == "fast" {
		return "This request needs multiple results. Select Default or High effort, or ask for one result at a time."
	}
	required := []string{"delegate_tasks"}
	for _, job := range action.Jobs {
		if job.Kind == "query_widget" {
			required = append(required, "ask_constructdb", "render_widget")
		} else {
			required = append(required, "inspect_catalog")
			// Draft workers can propose either meaning type. Both must be allowed.
			if job.Kind == "draft_meaning" {
				required = append(required, "upsert_description", "upsert_relationship")
			}
		}
	}
	for _, tool := range required {
		if !skillActionAllowed(tool, skills) {
			return "An attached skill does not allow the tools needed for these jobs."
		}
	}
	if action.Dashboard.Name != "" && (!skillActionAllowed("create_dashboard", skills) || !skillActionAllowed("pin_widget", skills)) {
		return "An attached skill does not allow dashboard creation and pinning."
	}
	return ""
}

// One bounded question request per query worker. The core planner shares its
// call/output budget across metadata navigation and retries. All requests use
// the authenticated user permissions and are cancelled with the parent turn.
func (s *Server) runQueryJob(ctx context.Context, authorization string, job queryJob) queryJobResult {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	request := buildWidgetQuestionRequest(job.Question, job.Collection)
	body, _ := json.Marshal(request)
	raw, status, err := s.callV2(ctx, authorization, http.MethodPost, "/v2/questions", body)
	if err != nil {
		return queryJobResult{reason: "The data query did not complete. Try this result again."}
	}
	answer, err := decodeJSONObject(raw)
	if err != nil {
		return queryJobResult{reason: "The query response could not be read."}
	}
	if status != http.StatusOK || answer["status"] != "answered" {
		return queryJobResult{reason: formatConstructDBAnswer(status, answer)}
	}
	widget, err := bindWidget(job.Widget, randomID("result_"), answer, request)
	if err != nil {
		return queryJobResult{reason: "Couldn't build this visualization: " + err.Error()}
	}
	return queryJobResult{widget: &widget}
}

func (s *Server) executeQueryJobs(ctx context.Context, stream *eventStream, identity Identity, authorization string, action chatAction) (string, []map[string]any, *ChatConfirmation) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	// Validate here too: callers cannot bypass the closed worker job interface.
	if reason := validateJobs(action); reason != "" {
		return reason, nil, nil
	}
	results := make(chan queryJobResult, len(action.Jobs)*8)
	// Resolve each source once, before starting queries. Siblings must not race
	// identical catalog lookups or send an unverified name as a query scope.
	type sourceResolution struct{ collection, reason string }
	sourcesByHint := map[string]sourceResolution{}
	prepared := append([]queryJob(nil), action.Jobs...)
	jobIDs := make([]string, len(prepared))
	for i := range jobIDs {
		jobIDs[i] = randomID("job_")
	}
	for i, job := range prepared {
		stream.step(jobIDs[i], job.Label, job.Kind, "queued", "Checking the data source.")
		if job.Kind != "query_widget" {
			continue
		}
		if _, found := sourcesByHint[job.Collection]; !found {
			collection, _, reason := s.resolveChatCollection(ctx, authorization, job.Collection, job.Question)
			sourcesByHint[job.Collection] = sourceResolution{collection, reason}
		}
	}
	for i, job := range prepared {
		resolved := sourcesByHint[job.Collection]
		if job.Kind == "query_widget" && resolved.reason != "" {
			results <- queryJobResult{index: i, reason: resolved.reason}
			continue
		}
		if job.Kind == "query_widget" {
			job.Collection = resolved.collection
		}
		stream.step(jobIDs[i], job.Label, job.Kind, "running", "Working on an independent task.")
		go func(index int, brief queryJob) {
			var result queryJobResult
			if brief.Kind == "query_widget" {
				result = s.runQueryJob(ctx, authorization, brief)
			} else {
				result = s.runCatalogJob(ctx, authorization, brief, func(detail string) { results <- queryJobResult{index: index, progress: detail} })
			}
			result.index = index
			results <- result
		}(i, job)
	}
	ordered := make([]queryJobResult, len(action.Jobs))
	trace := make([]map[string]any, 0, len(action.Jobs))
	for completed := 0; completed < len(action.Jobs); {
		result := <-results // Each HTTP call is context-bound; drain to preserve completed siblings.
		if result.progress != "" {
			stream.step(jobIDs[result.index], action.Jobs[result.index].Label, action.Jobs[result.index].Kind, "running", result.progress)
			continue
		}
		completed++
		if result.draft != nil && ctx.Err() != nil {
			result.reason = "Stopped before the draft could be saved for review."
		}
		if result.draft != nil && ctx.Err() == nil {
			if _, err := s.confirmCatalogDraft(ctx, stream, identity, result.draft); err != nil {
				result.reason = "The draft could not be saved for review."
			}
		}
		ordered[result.index] = result
		job := action.Jobs[result.index]
		status, detail := "complete", "Result checked and ready."
		if result.reason != "" {
			status, detail = "failed", result.reason
			if ctx.Err() != nil {
				status = "cancelled"
			}
		}
		stream.step(jobIDs[result.index], job.Label, job.Kind, status, detail)
		entry := map[string]any{"tool": job.Kind, "label": job.Label, "status": status}
		if result.widget != nil {
			stream.emit("widget", func(e *chatEvent) { e.ResultID, e.Payload = result.widget.ResultID, *result.widget })
			entry["widget"] = *result.widget
		} else {
			entry["reason"] = detail
			entry["summary"] = result.summary
			entry["cards"] = result.cards
		}
		trace = append(trace, entry)
	}
	sources := make([]inChatWidget, 0, len(action.Jobs))
	var failures []string
	for i, result := range ordered {
		if result.widget != nil {
			sources = append(sources, *result.widget)
		} else if result.reason != "" {
			failures = append(failures, "- "+action.Jobs[i].Label+": "+result.reason)
		}
	}
	text := fmt.Sprintf("%d of %d results are ready.", len(action.Jobs)-len(failures), len(action.Jobs))
	for i, result := range ordered {
		if result.reason == "" && result.summary != "" {
			text += "\n\n**" + action.Jobs[i].Label + "**\n" + result.summary
		}
	}
	if len(failures) > 0 {
		text += "\n\nCouldn't complete:\n" + strings.Join(failures, "\n")
	}
	if action.Dashboard.Name != "" && len(sources) > 0 && ctx.Err() == nil {
		stream.emit("tool_started", func(e *chatEvent) { e.Tool = "create_dashboard" })
		var dashboard Dashboard
		var err error
		if s.dashboardStore == nil {
			err = fmt.Errorf("dashboard store unavailable")
		} else {
			dashboard, err = s.dashboardStore.CreateWithWidgets(ctx, identity, action.Dashboard.Name, action.Dashboard.Description, sources)
		}
		if err != nil {
			text += "\n\nThe dashboard couldn't be saved. The completed results are still available here to pin."
			stream.emit("tool_finished", func(e *chatEvent) { e.Tool, e.Payload = "create_dashboard", map[string]any{"status": "failed"} })
		} else {
			s.recordDashboardAudit(ctx, identity, "dashboard.create", "dashboard", dashboard.ID, http.StatusCreated)
			payload := map[string]any{"status": "created", "dashboard": dashboard}
			stream.emit("tool_finished", func(e *chatEvent) { e.Tool, e.Payload = "create_dashboard", payload })
			trace = append(trace, map[string]any{"tool": "create_dashboard", "response": payload})
			stream.emit("ui_command", func(e *chatEvent) {
				e.Command = map[string]any{"version": "ui-command-v1", "command_id": randomID("cmd_"), "kind": "navigate", "to": "/dashboards/" + url.PathEscape(dashboard.ID)}
			})
			text += "\n\nSaved to **" + dashboard.Name + "**."
		}
	}
	return text, trace, nil
}
