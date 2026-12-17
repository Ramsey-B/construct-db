package uihost

import (
	"fmt"
	"strings"
	"time"
)

// Progress describes operations and their outcomes, never private model reasoning.
type chatStep struct {
	ID         string     `json:"id"`
	Label      string     `json:"label"`
	Status     string     `json:"status"`
	Detail     string     `json:"detail,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Kind       string     `json:"kind"`
}

func (s *eventStream) step(id, label, kind, status, detail string) {
	step := chatStep{ID: id, Label: label, Kind: kind, Status: status, Detail: detail, StartedAt: time.Now().UTC()}
	index := -1
	for i, old := range s.steps {
		if old.ID == id {
			step.StartedAt, index = old.StartedAt, i
			break
		}
	}
	if status != "running" && status != "queued" {
		now := time.Now().UTC()
		step.FinishedAt = &now
	}
	if index < 0 {
		s.steps = append(s.steps, step)
	} else {
		s.steps[index] = step
	}
	s.emit("activity", func(e *chatEvent) { e.Payload = step })
}

func toolLabel(tool string) string {
	switch tool {
	case "ask_constructdb":
		return "Query data"
	case "render_widget":
		return "Check and build visualization"
	case "search_collections":
		return "Find the data source"
	case "search_fields":
		return "Read field definitions"
	case "pin_widget":
		return "Add panel to dashboard"
	case "create_dashboard":
		return "Save dashboard"
	case "layout_dashboard_widget":
		return "Arrange dashboard panels"
	default:
		return strings.ReplaceAll(tool, "_", " ")
	}
}

func (s *eventStream) toolProgress(event chatEvent) {
	if event.Kind != "tool_started" && event.Kind != "tool_finished" {
		return
	}
	id := ""
	for i := len(s.steps) - 1; i >= 0; i-- {
		if s.steps[i].Kind == event.Tool && s.steps[i].Status == "running" {
			id = s.steps[i].ID
			break
		}
	}
	if id == "" {
		id = fmt.Sprintf("tool-%d", event.Sequence)
	}
	status, detail := "running", ""
	if event.Kind == "tool_finished" {
		status = "complete"
		if payload, ok := event.Payload.(map[string]any); ok {
			switch payload["status"] {
			case "refused", "abstained", "error", "failed":
				status = "failed"
			}
			if code, ok := payload["status"].(int); ok && code >= 400 {
				status = "failed"
			}
			if status == "failed" {
				detail, _ = payload["reason"].(string)
			}
		}
	}
	s.step(id, toolLabel(event.Tool), event.Tool, status, detail)
}

func (s *eventStream) finishSteps(stopped bool) {
	for _, step := range s.steps {
		if step.Status == "running" || step.Status == "queued" {
			status, detail := "failed", "This operation did not finish. See the response for details."
			if stopped {
				status, detail = "cancelled", "Stopped by request."
			}
			s.step(step.ID, step.Label, step.Kind, status, detail)
		}
	}
}
