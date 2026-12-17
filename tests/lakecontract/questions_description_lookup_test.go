package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// A real replacement removes a described field. Its surviving note must not
// invent a replacement field, disclose implicit examples or become a zero answer.
func TestLakeQuestionDescriptionRemovedField(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	calls := 0
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: lakeProposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "fields", "searches": []collectionapi.QuestionFieldLookup{{Collection: "measurements", DescriptionID: "temperature"}}}})
		}
		var meta struct {
			collectionapi.QuestionContext
			Navigation *collectionapi.QuestionFieldNavigation `json:"field_navigation"`
		}
		if json.Unmarshal(b, &meta) != nil || len(meta.Collections) != 1 || len(meta.Collections[0].Fields) != 0 || meta.Navigation == nil || len(meta.Navigation.Searches) != 1 || len(meta.Navigation.Searches[0].FieldIDs) != 0 || meta.Navigation.EmptySearchesRemaining != 1 {
			t.Fatal("removed field was fabricated", string(b))
		}
		return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context","clarification":"The described temperature field is unavailable."}}`), nil
	})}
	h.open()
	defer h.close()
	doc := map[string]any{"z9": 25}
	for i := 0; i < 180; i++ {
		doc[fmt.Sprintf("attr%03d", i)] = i
	}
	raw, _ := json.Marshal(doc)
	w := h.write("primary", "measurements", "r1", string(raw), false)
	g := h.ready("primary", "measurements", []collectionapi.After{{RecordID: "r1", OperationID: w.op}})
	id := ""
	for _, f := range h.fields("primary", "measurements", g) {
		if f.Path == `$["z9"]` {
			id = f.ID
		}
	}
	if id == "" {
		t.Fatal("fixture field absent")
	}
	h.metadata("primary", "PUT", "descriptions/temperature", schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{"measurements"}, Field: id}, Text: "Temperature in degrees Celsius."}, 200)
	// Use the same tenant as the authenticated primary fixture.
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "measurements"}
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	ports, err := lakerecords.NewCollectionAPI(a, h.r, repo)
	if err != nil {
		t.Fatal(err)
	}
	page, err := ports.FieldByID(context.Background(), c, g.Generation, id)
	if err != nil || len(page.Fields) != 1 || page.Fields[0].ID != id || page.Fields[0].Examples != nil || page.NextPath != "" || page.Source != g.Source {
		t.Fatal("indexed field lookup", page, err)
	}
	delete(doc, "z9")
	raw, _ = json.Marshal(doc)
	w = h.write("primary", "measurements", "r1", string(raw), false)
	current := h.ready("primary", "measurements", []collectionapi.After{{RecordID: "r1", OperationID: w.op}})
	if _, err = ports.FieldByID(context.Background(), c, g.Generation, id); !errors.Is(err, collectionapi.ErrConflict) {
		t.Fatal("old generation accepted", err)
	}
	if _, err = ports.FieldByID(context.Background(), c, current.Generation, id); !errors.Is(err, collectionapi.ErrMissing) {
		t.Fatal("removed field not missing", err)
	}
	c.TenantID += "-other"
	if _, err = ports.FieldByID(context.Background(), c, current.Generation, id); !errors.Is(err, collectionapi.ErrMissing) {
		t.Fatal("cross-tenant lookup", err)
	}
	b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: "How many measurements have temperature above 10 degrees Celsius?", Scope: []collectionapi.QuestionScope{{Collection: "measurements"}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
	var out collectionapi.QuestionResult
	if json.Unmarshal(b, &out) != nil || calls != 2 || out.Status != "abstained" || out.Reason != "insufficient_context" || out.Result != nil || len(out.ExecutedQueries) != 0 {
		t.Fatal("removed description fabricated an answer", string(b))
	}
}
