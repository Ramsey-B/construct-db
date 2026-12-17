package uihost

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

var errWidgetResultNotFound = errors.New("widget result was not produced by a tool in this thread")

var widgetKinds = map[string]bool{
	"bar": true, "line": true, "area": true, "scatter": true, "pie": true,
	"heatmap": true, "gauge": true, "table": true, "stat": true, "timeline": true,
}

func buildWidgetQuestionRequest(question, collection string) map[string]any {
	request := map[string]any{"question": question, "retain_snapshot": true}
	if collection != "" {
		request["scope"] = []map[string]string{{"collection": collection}}
	}
	return request
}

type chatWidgetRequest struct {
	Kind        string            `json:"kind"`
	Title       string            `json:"title"`
	ResultID    string            `json:"result_id"`
	Encoding    map[string]string `json:"encoding"`
	Stacked     bool              `json:"stacked"`
	Sort        string            `json:"sort"`
	Limit       int               `json:"limit"`
	InnerRadius float64           `json:"inner_radius"`
	Min         *float64          `json:"min"`
	Max         *float64          `json:"max"`
	Columns     []string          `json:"columns"`
}

type widgetColumn struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Ordered bool   `json:"ordered,omitempty"`
}

type widgetData struct {
	Columns        []widgetColumn   `json:"columns"`
	Rows           []map[string]any `json:"rows"`
	NextCursor     string           `json:"next_cursor,omitempty"`
	PageCollection string           `json:"page_collection,omitempty"`
	ExactResult    json.RawMessage  `json:"exact_result"`
}

type inChatWidget struct {
	Version     string             `json:"version"`
	WidgetID    string             `json:"widget_id"`
	ResultID    string             `json:"result_id"`
	Title       string             `json:"title"`
	Description string             `json:"description,omitempty"`
	Component   widgetComponent    `json:"component"`
	Query       widgetQueryBinding `json:"query"`
	Data        widgetData         `json:"data"`
}

type widgetComponent struct {
	Text     string            `json:"text,omitempty"`
	Kind     string            `json:"kind"`
	Encoding map[string]string `json:"encoding"`
	Options  map[string]any    `json:"options,omitempty"`
	Table    map[string]any    `json:"table,omitempty"`
}

type widgetQueryBinding struct {
	Version       string         `json:"version"`
	Request       map[string]any `json:"request"`
	RefreshPolicy string         `json:"refresh_policy"`
	Provenance    map[string]any `json:"provenance"`
	Snapshot      map[string]any `json:"snapshot,omitempty"`
}

func decodeJSONObject(raw []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var out map[string]any
	if err := decoder.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func bindWidget(request chatWidgetRequest, resultID string, answer map[string]any, questionRequest map[string]any) (inChatWidget, error) {
	if !widgetKinds[request.Kind] {
		return inChatWidget{}, fmt.Errorf("unsupported widget kind %q", request.Kind)
	}
	data, err := widgetRows(answer)
	if err != nil {
		return inChatWidget{}, err
	}
	encoding, err := bindWidgetEncoding(request.Kind, request.Encoding, data.Columns, data.Rows)
	if err != nil {
		return inChatWidget{}, err
	}
	options := map[string]any{}
	if request.Stacked {
		options["stacked"] = true
	}
	if request.Sort != "" {
		options["sort"] = request.Sort
	}
	if request.Limit > 0 {
		if request.Limit > 1000 {
			return inChatWidget{}, errors.New("widget limit exceeds 1000 rows")
		}
		options["limit"] = request.Limit
	}
	if request.InnerRadius > 0 {
		options["inner_radius"] = request.InnerRadius
	}
	if request.Min != nil {
		options["min"] = *request.Min
	}
	if request.Max != nil {
		options["max"] = *request.Max
	}
	table := map[string]any{}
	if len(request.Columns) > 0 {
		for _, name := range request.Columns {
			if !hasWidgetColumn(data.Columns, name) {
				return inChatWidget{}, fmt.Errorf("widget names missing column %q", name)
			}
		}
		table["columns"] = request.Columns
	}
	exact, _ := json.Marshal(answerResult(answer))
	data.ExactResult = exact
	if plan, ok := answer["plan"].(map[string]any); ok {
		data.PageCollection, _ = plan["output"].(string)
		if data.PageCollection == "" {
			data.PageCollection, _ = plan["collection"].(string)
		}
	}
	title := strings.TrimSpace(request.Title)
	if title == "" {
		title = strings.Title(request.Kind) //nolint:staticcheck -- stable user-facing fallback
	}
	provenance := map[string]any{"ui_result_id": resultID, "answered_at": time.Now().UTC().Format(time.RFC3339Nano)}
	for _, key := range []string{"plan", "executed_queries", "selected_relationships"} {
		if value, ok := answer[key]; ok {
			provenance[key] = value
		}
	}
	if followUp, ok := answer["follow_up"].(map[string]any); ok && len(followUp) > 0 {
		provenance["follow_up"] = followUp
	}
	binding := widgetQueryBinding{Version: "query-binding-v1", Request: questionRequest, RefreshPolicy: "current", Provenance: provenance}
	if result, ok := answer["result"].(map[string]any); ok {
		if snapshot, ok := result["snapshot"].(map[string]any); ok {
			binding.Snapshot = snapshot
		}
	}
	return inChatWidget{
		Version: "in-chat-widget-v1", WidgetID: randomID("widget_"), ResultID: resultID,
		Title: title, Component: widgetComponent{Kind: request.Kind, Encoding: encoding, Options: options, Table: table},
		Query: binding, Data: data,
	}, nil
}

func answerResult(answer map[string]any) any {
	if value, ok := answer["result"]; ok {
		return value
	}
	return answer["page"]
}

func widgetRows(answer map[string]any) (widgetData, error) {
	value := answerResult(answer)
	result, ok := value.(map[string]any)
	if !ok {
		return widgetData{}, errors.New("widget requires an answered ConstructDB result")
	}
	data := widgetData{Rows: make([]map[string]any, 0)}
	if groups, ok := result["groups"].([]any); ok && len(groups) > 0 {
		maxKeys := 0
		for _, rawGroup := range groups {
			group, ok := rawGroup.(map[string]any)
			if !ok {
				return widgetData{}, errors.New("grouped answer has an invalid row")
			}
			keys, _ := group["keys"].([]any)
			if len(keys) > maxKeys {
				maxKeys = len(keys)
			}
			row := map[string]any{}
			for index, rawKey := range keys {
				key, _ := rawKey.(map[string]any)
				name := fmt.Sprintf("group_%d", index+1)
				if key["state"] == "missing" {
					row[name] = "(missing)"
				} else {
					row[name] = key["value"]
				}
			}
			if sum, exists := group["sum"]; exists {
				row["sum"] = sum
			} else {
				row["count"] = group["count"]
			}
			data.Rows = append(data.Rows, row)
		}
		for index := 0; index < maxKeys; index++ {
			name := fmt.Sprintf("group_%d", index+1)
			data.Columns = append(data.Columns, widgetColumn{Name: name, Type: inferColumnType(data.Rows, name), Ordered: columnOrdered(data.Rows, name)})
		}
		measure := "count"
		if _, ok := data.Rows[0]["sum"]; ok {
			measure = "sum"
		}
		data.Columns = append(data.Columns, widgetColumn{Name: measure, Type: "number"})
		return data, nil
	}
	if records, ok := result["records"].([]any); ok {
		return recordWidgetData(data, records, result), nil
	}
	if records, ok := result["records"].([]map[string]any); ok {
		items := make([]any, len(records))
		for i := range records {
			items[i] = records[i]
		}
		return recordWidgetData(data, items, result), nil
	}
	if sum, ok := result["sum"]; ok {
		data.Columns = []widgetColumn{{Name: "value", Type: "number"}}
		data.Rows = append(data.Rows, map[string]any{"value": sum})
		return data, nil
	}
	if count, ok := result["count"]; ok {
		data.Columns = []widgetColumn{{Name: "value", Type: "number"}}
		data.Rows = append(data.Rows, map[string]any{"value": count})
		return data, nil
	}
	return widgetData{}, errors.New("ConstructDB answer has no bindable rows or aggregate")
}

func recordWidgetData(data widgetData, records []any, result map[string]any) widgetData {
	data.Columns = []widgetColumn{{Name: "id", Type: "string"}, {Name: "raw", Type: "json"}}
	for _, item := range records {
		record, _ := item.(map[string]any)
		data.Rows = append(data.Rows, map[string]any{"id": record["id"], "raw": record["raw"]})
	}
	data.NextCursor, _ = result["next_cursor"].(string)
	return data
}

func inferColumnType(rows []map[string]any, name string) string {
	for _, row := range rows {
		value := row[name]
		switch typed := value.(type) {
		case json.Number:
			return "number"
		case float64, float32, int, int64:
			return "number"
		case bool:
			return "boolean"
		case string:
			if _, err := time.Parse(time.RFC3339, typed); err == nil {
				return "time"
			}
			return "string"
		}
	}
	return "string"
}

func columnOrdered(rows []map[string]any, name string) bool {
	if len(rows) < 2 {
		return true
	}
	typeName := inferColumnType(rows, name)
	if typeName != "number" && typeName != "time" {
		return false
	}
	previous := ""
	for index, row := range rows {
		current := sortableWidgetValue(row[name], typeName)
		if index > 0 && current < previous {
			return false
		}
		previous = current
	}
	return true
}

func sortableWidgetValue(value any, typeName string) string {
	if typeName == "number" {
		number, _ := strconv.ParseFloat(fmt.Sprint(value), 64)
		return fmt.Sprintf("%024.8f", number)
	}
	if parsed, err := time.Parse(time.RFC3339, fmt.Sprint(value)); err == nil {
		return parsed.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(value)
}

func bindWidgetEncoding(kind string, requested map[string]string, columns []widgetColumn, rows []map[string]any) (map[string]string, error) {
	encoding := make(map[string]string, len(requested))
	for role, name := range requested {
		if name == "" {
			continue
		}
		if !hasWidgetColumn(columns, name) {
			return nil, fmt.Errorf("widget names missing column %q", name)
		}
		encoding[role] = name
	}
	category := widgetColumn{}
	if len(columns) > 1 && columns[0].Type != "json" {
		category = columns[0]
	}
	ordered := firstColumn(columns, func(column widgetColumn) bool {
		return column.Ordered && (column.Type == "number" || column.Type == "time")
	})
	timeColumn := firstColumn(columns, func(column widgetColumn) bool {
		return column.Ordered && column.Type == "time"
	})
	numbers := filterColumns(columns, func(column widgetColumn) bool { return column.Type == "number" })
	if kind == "table" {
		return encoding, nil
	}
	if len(rows) == 0 {
		return nil, errors.New("widget result is empty")
	}
	setDefault := func(role, name string) {
		if encoding[role] == "" {
			encoding[role] = name
		}
	}
	switch kind {
	case "stat", "gauge":
		if len(rows) != 1 || len(numbers) < 1 {
			return nil, fmt.Errorf("%s needs one numeric measure", kind)
		}
		setDefault("value", numbers[len(numbers)-1].Name)
		if !columnIsNumeric(columns, encoding["value"]) {
			return nil, fmt.Errorf("%s needs one numeric measure", kind)
		}
	case "bar", "pie":
		if category.Name == "" || len(numbers) < 1 {
			return nil, fmt.Errorf("%s needs a category and numeric value", kind)
		}
		setDefault("x", category.Name)
		setDefault("value", numbers[len(numbers)-1].Name)
		setDefault("y", numbers[len(numbers)-1].Name)
	case "line", "area":
		if ordered.Name == "" || len(numbers) < 2 && (len(numbers) < 1 || numbers[0].Name == ordered.Name) {
			return nil, fmt.Errorf("%s needs ordered x and numeric y", kind)
		}
		setDefault("x", ordered.Name)
		for _, column := range numbers {
			if column.Name != encoding["x"] {
				setDefault("y", column.Name)
				break
			}
		}
		if !columnIsOrdered(columns, encoding["x"]) || !columnIsNumeric(columns, encoding["y"]) {
			return nil, fmt.Errorf("%s needs ordered x and numeric y", kind)
		}
	case "scatter":
		if len(numbers) < 2 {
			return nil, errors.New("scatter needs two numeric axes")
		}
		setDefault("x", numbers[0].Name)
		setDefault("y", numbers[1].Name)
	case "heatmap":
		if len(columns) < 3 || len(numbers) < 1 {
			return nil, errors.New("heatmap needs two axes and numeric value")
		}
		setDefault("x", columns[0].Name)
		setDefault("y", columns[1].Name)
		setDefault("value", numbers[len(numbers)-1].Name)
	case "timeline":
		if timeColumn.Name == "" {
			return nil, errors.New("timeline needs ordered time and a label")
		}
		setDefault("x", timeColumn.Name)
		for _, column := range columns {
			if column.Name != timeColumn.Name {
				setDefault("value", column.Name)
				break
			}
		}
	}
	for _, role := range []string{"value", "y"} {
		if name := encoding[role]; name != "" && (kind != "timeline" || role != "value") && !columnIsNumeric(columns, name) {
			return nil, fmt.Errorf("%s needs numeric %s", kind, role)
		}
	}
	return encoding, nil
}

func hasWidgetColumn(columns []widgetColumn, name string) bool {
	for _, column := range columns {
		if column.Name == name {
			return true
		}
	}
	return false
}
func columnIsNumeric(columns []widgetColumn, name string) bool {
	for _, column := range columns {
		if column.Name == name {
			return column.Type == "number"
		}
	}
	return false
}
func columnIsOrdered(columns []widgetColumn, name string) bool {
	for _, column := range columns {
		if column.Name == name {
			return column.Ordered
		}
	}
	return false
}
func firstColumn(columns []widgetColumn, match func(widgetColumn) bool) widgetColumn {
	for _, column := range columns {
		if match(column) {
			return column
		}
	}
	return widgetColumn{}
}
func filterColumns(columns []widgetColumn, match func(widgetColumn) bool) []widgetColumn {
	out := make([]widgetColumn, 0)
	for _, column := range columns {
		if match(column) {
			out = append(out, column)
		}
	}
	return out
}

func widgetsFromEvents(events []chatEvent) json.RawMessage {
	widgets := make([]any, 0)
	for _, event := range events {
		if event.Kind == "widget" && event.Payload != nil {
			widgets = append(widgets, event.Payload)
		}
	}
	raw, _ := json.Marshal(widgets)
	return raw
}

func sortedWidgetRows(rows []map[string]any, column string) []map[string]any {
	out := append([]map[string]any(nil), rows...)
	sort.SliceStable(out, func(i, j int) bool { return fmt.Sprint(out[i][column]) < fmt.Sprint(out[j][column]) })
	return out
}
