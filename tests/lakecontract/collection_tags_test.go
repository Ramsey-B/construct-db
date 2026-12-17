package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeCollectionTags(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	calls := 0
	discoveryStep := -1
	planner := lakeProposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		if discoveryStep == 0 {
			discoveryStep++
			return json.Marshal(map[string]any{"version": "collection-discovery-v1", "decision": map[string]any{"action": "search", "search": schemacatalog.CollectionSearch{Limit: 20, Tags: []string{"devices", "intune"}}}})
		}
		if discoveryStep == 1 {
			discoveryStep++
			return json.Marshal(map[string]any{"version": "collection-discovery-v1", "decision": map[string]any{"action": "select", "collections": []string{"intune_devices"}}})
		}
		var meta collectionapi.QuestionContext
		if json.Unmarshal(raw, &meta) != nil || len(meta.Collections) != 1 || !reflect.DeepEqual(meta.Collections[0].Tags, []string{"devices", "intune"}) || len(meta.Relations) != 0 {
			return nil, fmt.Errorf("unexpected tag metadata: %s", raw)
		}
		calls++
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": queryspec.Plan{Collection: "intune_devices", Mode: "count", Output: "left"}}})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	for _, col := range []string{"intune_devices", "crowdstrike_devices"} {
		tags := []string{" Devices "}
		if col == "intune_devices" {
			tags = append(tags, "intune")
		}
		h.expect("primary", col, "PUT", "/tags", schemacatalog.CollectionTagsWrite{Tags: tags}, "", 200)
		m := h.write("primary", col, "d1", `{"id":"d1","name":"laptop"}`, false)
		h.ready("primary", col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	}
	search := func(token string, want int) {
		b := h.metadata(token, "POST", "collections/search", schemacatalog.CollectionSearch{Limit: 20, Tags: []string{"devices"}}, 200)
		var page schemacatalog.CollectionPage
		if json.Unmarshal(b, &page) != nil || len(page.Collections) != want {
			t.Fatal(string(b))
		}
		for _, c := range page.Collections {
			if c.TagsRevision != 1 || len(c.Tags) == 0 {
				t.Fatal(c)
			}
		}
	}
	search("primary", 2)
	search("other", 0)
	h.expect("other", "intune_devices", "PUT", "/tags", schemacatalog.CollectionTagsWrite{Tags: []string{"devices"}}, "", 403)
	h.expect("primary", "intune_devices", "PUT", "/tags", schemacatalog.CollectionTagsWrite{Tags: []string{"wrong"}}, "", 409)
	question := func(want int64) {
		b := h.metadata("primary", "POST", "questions", map[string]any{"question": "How many Intune device records?", "scope": []map[string]any{{"collection": "intune_devices"}}}, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || out.Status != "answered" || out.Result == nil || out.Result.Count != want {
			t.Fatal(string(b))
		}
	}
	question(1)
	m := h.write("primary", "intune_devices", "d2", `{"id":"d2","new_field":true}`, false)
	h.ready("primary", "intune_devices", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	h.close()
	h.open()
	search("primary", 2)
	question(2)
	discoveryStep = 0
	b := h.metadata("primary", "POST", "questions", map[string]any{"question": "How many Intune device records?", "discover": true}, 200)
	var answer collectionapi.QuestionResult
	if json.Unmarshal(b, &answer) != nil || answer.Status != "answered" || answer.Result == nil || answer.Result.Count != 2 || discoveryStep != 2 {
		t.Fatal(string(b))
	}
	h.expect("primary", "intune_devices", "PUT", "/tags", schemacatalog.CollectionTagsWrite{ExpectedRevision: 1, Tags: []string{}}, "", 200)
	search("primary", 1)
	if calls != 3 {
		t.Fatal("model calls", calls)
	}
	t.Logf("warehouse=%s; tags before ingest, search, isolation, CAS, schema refresh/restart and three scripted exact bucket counts (one tag-discovered scope) pass", warehouse)
}
