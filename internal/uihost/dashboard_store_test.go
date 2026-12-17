package uihost

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestPackDashboardWidgetsUsesTwelveColumnsWithoutOverlap(t *testing.T) {
	widgets := []DashboardWidget{
		{ID: "k1", Component: widgetComponent{Kind: "stat"}, Layout: dashboardLayout{Hint: "kpi"}},
		{ID: "k2", Component: widgetComponent{Kind: "stat"}, Layout: dashboardLayout{Hint: "kpi"}},
		{ID: "k3", Component: widgetComponent{Kind: "stat"}, Layout: dashboardLayout{Hint: "kpi"}},
		{ID: "k4", Component: widgetComponent{Kind: "stat"}, Layout: dashboardLayout{Hint: "kpi"}},
		{ID: "main", Component: widgetComponent{Kind: "line"}, Layout: dashboardLayout{Hint: "full"}},
		{ID: "table", Component: widgetComponent{Kind: "table"}, Layout: dashboardLayout{Hint: "full"}},
	}
	packed := packDashboardWidgets(widgets)
	for index := 0; index < 4; index++ {
		if packed[index].Layout.Row != 0 || packed[index].Layout.Column != index*3 || packed[index].Layout.Width != 3 {
			t.Fatalf("KPI %d did not fill the first row: %+v", index, packed[index].Layout)
		}
	}
	if packed[4].Layout.Row != 1 || packed[4].Layout.Column != 0 || packed[4].Layout.Width != 12 {
		t.Fatalf("main widget did not start on a full row: %+v", packed[4].Layout)
	}
	if packed[5].Layout.Row != 4 || packed[5].Layout.Column != 0 || packed[5].Layout.Width != 12 {
		t.Fatalf("table did not follow the main widget: %+v", packed[5].Layout)
	}
	for left := range packed {
		for right := left + 1; right < len(packed); right++ {
			if layoutsOverlap(packed[left].Layout, packed[right].Layout) {
				t.Fatalf("%s overlaps %s", packed[left].ID, packed[right].ID)
			}
		}
	}
}

func TestPackDashboardWidgetsRepacksAfterDelete(t *testing.T) {
	widgets := make([]DashboardWidget, 0, 4)
	for _, id := range []string{"k1", "k2", "k3", "k4"} {
		widgets = append(widgets, DashboardWidget{ID: id, Component: widgetComponent{Kind: "stat"}, Layout: dashboardLayout{Hint: "kpi"}})
	}
	widgets = append(widgets[:1], widgets[2:]...)
	packed := packDashboardWidgets(widgets)
	for index, widget := range packed {
		if widget.Layout.Order != index || widget.Layout.Column != index*3 || widget.Layout.Row != 0 {
			t.Fatalf("widget %s left a gap after delete: %+v", widget.ID, widget.Layout)
		}
	}
}

func layoutsOverlap(left, right dashboardLayout) bool {
	return left.Column < right.Column+right.Width && left.Column+left.Width > right.Column && left.Row < right.Row+right.Height && left.Row+left.Height > right.Row
}

func TestDashboardWidgetHydratesLastSuccessfulAnswerFromBinding(t *testing.T) {
	widget := DashboardWidget{Queries: []widgetQueryBinding{{Provenance: map[string]any{"answered_at": "2026-11-03T12:34:56Z"}}}}
	hydrateLastSuccessfulAt(&widget)
	if widget.LastSuccessfulAt == nil || !widget.LastSuccessfulAt.Equal(time.Date(2026, 11, 3, 12, 34, 56, 0, time.UTC)) {
		t.Fatalf("last successful answer was not hydrated: %v", widget.LastSuccessfulAt)
	}
}

func TestDashboardWidgetDefinitionContainsNoResultOrLayout(t *testing.T) {
	definition := dashboardWidgetDefinition{
		Version: "dashboard-widget-definition-v1", Name: "Risk", Description: "Exact risk count",
		Component: widgetComponent{Kind: "stat", Encoding: map[string]string{"value": "count"}},
		Queries:   []widgetQueryBinding{{Version: "query-binding-v1", Request: map[string]any{"question": "How many?"}, RefreshPolicy: "current", Provenance: map[string]any{}}},
	}
	raw, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"result_id", "exact_result", "layout", "dashboard_id", "widget_id"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("export leaked %s: %s", forbidden, raw)
		}
	}
}
