package uihost

import (
	"encoding/json"
	"strings"
	"testing"
)

func groupedAnswer(values []any, measure string) map[string]any {
	groups := make([]any, 0, len(values))
	for index, value := range values {
		row := map[string]any{
			"keys":  []any{map[string]any{"type": "string", "state": "value", "value": value}},
			measure: json.Number(string(rune('1' + index))),
		}
		groups = append(groups, row)
	}
	return map[string]any{"status": "answered", "result": map[string]any{"groups": groups, "count": json.Number("3")}}
}

func TestWidgetBindUsesExactGroupedResultAndClosedColumns(t *testing.T) {
	answer := groupedAnswer([]any{"critical", "high"}, "count")
	widget, err := bindWidget(chatWidgetRequest{Kind: "bar", Title: "Alerts", Encoding: map[string]string{}}, "result_exact", answer, buildWidgetQuestionRequest("Count alerts by severity", "alerts"))
	if err != nil {
		t.Fatal(err)
	}
	if widget.ResultID != "result_exact" || widget.Component.Encoding["x"] != "group_1" || widget.Component.Encoding["y"] != "count" {
		t.Fatalf("unexpected binding: %#v", widget)
	}
	if string(widget.Data.ExactResult) != `{"count":3,"groups":[{"count":1,"keys":[{"state":"value","type":"string","value":"critical"}]},{"count":2,"keys":[{"state":"value","type":"string","value":"high"}]}]}` {
		t.Fatalf("exact result changed: %s", widget.Data.ExactResult)
	}
	_, err = bindWidget(chatWidgetRequest{Kind: "bar", Encoding: map[string]string{"x": "fabricated_column"}}, "result_exact", answer, buildWidgetQuestionRequest("x", ""))
	if err == nil || !strings.Contains(err.Error(), "missing column") {
		t.Fatalf("missing column did not fail closed: %v", err)
	}
}

func TestLineWidgetRequiresOrderedXAndNumericY(t *testing.T) {
	answer := groupedAnswer([]any{"2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z"}, "count")
	widget, err := bindWidget(chatWidgetRequest{Kind: "line", Encoding: map[string]string{}}, "result_line", answer, buildWidgetQuestionRequest("Devices over time", "devices"))
	if err != nil {
		t.Fatal(err)
	}
	if widget.Component.Encoding["x"] != "group_1" || widget.Component.Encoding["y"] != "count" {
		t.Fatalf("line roles not bound: %#v", widget.Component.Encoding)
	}
	unordered := groupedAnswer([]any{"west", "east"}, "count")
	if _, err = bindWidget(chatWidgetRequest{Kind: "line", Encoding: map[string]string{}}, "result_bad", unordered, buildWidgetQuestionRequest("Devices over time", "devices")); err == nil || !strings.Contains(err.Error(), "ordered x and numeric y") {
		t.Fatalf("unordered line admitted: %v", err)
	}
}

func TestWidgetQuestionWrapperNeverProxiesNeededShape(t *testing.T) {
	request := buildWidgetQuestionRequest("Count devices by day", "devices")
	raw, _ := json.Marshal(request)
	if strings.Contains(string(raw), "needed_shape") {
		t.Fatalf("internal shape leaked into v2 request: %s", raw)
	}
	for key := range request {
		if key != "question" && key != "retain_snapshot" && key != "scope" {
			t.Fatalf("unsupported v2 field %q", key)
		}
	}
}
