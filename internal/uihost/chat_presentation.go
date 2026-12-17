package uihost

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// Single exact values are readable as prose. Multi-row answers need a usable
// table; explicit visualization requests still go through render_widget.
func presentDataAnswer(stream *eventStream, status int, answer map[string]any, resultID string, request map[string]any) string {
	if status != http.StatusOK || answer["status"] != "answered" {
		return formatConstructDBAnswer(status, answer)
	}
	if result, ok := answer["result"].(map[string]any); ok && result["complete"] == true && result["groups"] == nil && result["records"] == nil {
		if result["sum"] != nil {
			total, _ := json.Marshal(result["sum"])
			return "Total: " + string(total) + "."
		}
		if result["count"] != nil && result["sum"] == nil {
			return formatConstructDBAnswer(status, answer)
		}
	}
	widget, err := bindWidget(chatWidgetRequest{Kind: "table", Title: "Query results"}, resultID, answer, request)
	if err != nil {
		return "I couldn't display this result safely: " + err.Error() + "."
	}
	stream.emit("widget", func(e *chatEvent) { e.ResultID, e.Payload = widget.ResultID, widget })
	return widgetSummary(widget)
}

func widgetSummary(widget inChatWidget) string {
	if widget.Component.Kind == "table" {
		if len(widget.Data.Rows) == 0 {
			return "No matching rows were returned. You can adjust the filters below."
		}
		if widget.Data.NextCursor != "" {
			return fmt.Sprintf("Showing the first %d rows. Use the table to load more, sort, filter, or choose columns.", len(widget.Data.Rows))
		}
		return fmt.Sprintf("%d rows returned. You can sort, filter, choose columns, or pin this result to a dashboard.", len(widget.Data.Rows))
	}
	return "Here is " + widget.Title + ". You can pin it to a dashboard or ask me to change the visualization."
}
