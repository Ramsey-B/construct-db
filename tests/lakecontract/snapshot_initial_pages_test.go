package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemapg"
)

func TestLakeSnapshotInitialPages(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, projected := range []bool{false, true} {
		name := "raw"
		if projected {
			name = "projected"
		}
		t.Run(name, func(t *testing.T) { runSnapshotInitialPages(t, projected) })
	}
}

func runSnapshotInitialPages(t *testing.T, projected bool) {
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		a, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	var plan queryspec.Plan
	calls := 0
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: lakeProposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	q := f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"})
	q.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	q.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{f.pred("assets", `$["members"][]["active"]`, "eq", "true")}}, {Predicates: []queryspec.Predicate{f.pred("assets", `$["region"]`, "eq", `"west"`)}}}
	oracle := treeAnswer(t, h, q, 2, "", "a1", "a3")
	q.Limits.Rows = 1
	plan = q.Plan
	in := collectionapi.QuestionRequest{Question: "Return all matching assets and retain this selection.", RetainSnapshot: true, Limits: q.Limits}
	for _, c := range q.Collections {
		in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: c.Collection})
	}
	b := h.metadata("primary", "POST", "questions", in, 200)
	var answer collectionapi.QuestionResult
	if json.Unmarshal(b, &answer) != nil || answer.Status != "answered" || answer.Result != nil || answer.Page == nil || answer.FollowUp == nil || answer.FollowUp.DataPolicy != "previous_snapshot" || answer.FollowUp.Snapshot == nil || calls != 1 {
		t.Fatal("initial retained overflow", string(b), calls)
	}
	first := *answer.Page
	if !first.PageComplete || !first.HasMore || first.Returned != 1 || !reflect.DeepEqual(first.Records, oracle.Records[:1]) || !reflect.DeepEqual(first.Snapshot, answer.FollowUp.Snapshot) || !reflect.DeepEqual(first.ExecutedQueries, answer.ExecutedQueries) {
		t.Fatal("initial page contract", first)
	}
	// Direct creation exposes a page, never count=0/complete=false wrapping it.
	page := decodeInitialSnapshotPage(t, h.expect("primary", "assets", "POST", "/queries/snapshots/start", q, "", 200))
	if !reflect.DeepEqual(page.Records, first.Records) || !page.HasMore {
		t.Fatal("direct initial page", page)
	}
	// The ordinary whole-result endpoint retains its budget/refusal contract.
	h.expect("primary", "assets", "POST", "/queries/execute", q, "", 422)
	// Exercise fitting, empty, count and sum starts without changing their shape.
	whole := q
	whole.Limits.Rows = 100
	for _, mode := range []string{"records", "count", "sum", "empty"} {
		query := whole
		query.Plan.Mode = mode
		want := int64(2)
		if mode == "sum" {
			query.Plan.SumField = f.fields["assets"][`$["cost"]`]
		}
		if mode == "empty" {
			query.Plan.Mode = "records"
			query.Plan.Predicates = append(append([]queryspec.Predicate{}, q.Plan.Predicates...), f.pred("assets", `$["cost"]`, "lt", "0"))
			want = 0
		}
		b = h.expect("primary", "assets", "POST", "/queries/snapshots/start", query, "", 200)
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != want || result.Snapshot == nil || strings.Contains(string(b), `"page_complete"`) {
			t.Fatal("fitting shape", mode, string(b))
		}
		if mode == "records" && !reflect.DeepEqual(result.Records, oracle.Records) || mode == "sum" && (result.Sum == nil || *result.Sum != "9007199254741000") {
			t.Fatal("whole result changed", mode, string(b))
		}
	}
	// Byte prefixes can require a page even when the row budget does not.
	bytesQuery := whole
	bytesQuery.Limits.Bytes = len(oracle.Records[0].Raw)
	bytesPage := decodeInitialSnapshotPage(t, h.expect("primary", "assets", "POST", "/queries/snapshots/start", bytesQuery, "", 200))
	if !bytesPage.HasMore || !reflect.DeepEqual(bytesPage.Records, oracle.Records[:1]) {
		t.Fatal("byte-prefix selection", bytesPage)
	}
	var before, after int
	countStates := func(dst *int) {
		t.Helper()
		if err := db.QueryRow(`SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	countStates(&before)
	bytesQuery.Limits.Bytes = 1
	h.expect("primary", "assets", "POST", "/queries/snapshots/start", bytesQuery, "", 422)
	countStates(&after)
	if before != after {
		t.Fatal("oversized record created retained state", before, after)
	}
	m := h.write("primary", "assets", "a1", `{"cost":"changed","members":[]}`, false)
	d := h.write("primary", "assets", "a3", "", true)
	h.ready("primary", "assets", []collectionapi.After{{RecordID: "a1", OperationID: m.op}, {RecordID: "a3", OperationID: d.op}})
	d = h.write("primary", "people", "p2", "", true)
	h.ready("primary", "people", []collectionapi.After{{RecordID: "p2", OperationID: d.op}})
	h.close()
	h.open()
	last := decodeInitialSnapshotPage(t, h.expect("primary", first.CursorCollection, "POST", "/queries/pages/continue", map[string]string{"cursor": first.NextCursor}, "", 200))
	if last.HasMore || !reflect.DeepEqual(last.Records, oracle.Records[1:]) || !reflect.DeepEqual(last.Collections, first.Collections) || !reflect.DeepEqual(last.Snapshot, first.Snapshot) || !last.ExpiresAt.Equal(first.ExpiresAt) || calls != 1 {
		t.Fatal("historical continuation drift", last)
	}
	plan.Mode = "count"
	b = h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": answer.FollowUp}, 200)
	var count collectionapi.QuestionResult
	if json.Unmarshal(b, &count) != nil || count.Result == nil || count.Result.Count != 2 || calls != 2 {
		t.Fatal("first page became selection", string(b), calls)
	}
	sum := answer.ExecutedQueries[0]
	sum.Plan.Mode, sum.Plan.SumField = "sum", f.fields["assets"][`$["cost"]`]
	b = h.expect("primary", "assets", "POST", "/queries/snapshots/execute", map[string]any{"token": first.Snapshot.Token, "query": sum}, "", 200)
	var summed collectionapi.Result
	if json.Unmarshal(b, &summed) != nil || !summed.Complete || summed.Count != 2 || summed.Sum == nil || *summed.Sum != "9007199254741000" {
		t.Fatal("historical exact sum", string(b))
	}
	related := answer.ExecutedQueries[0]
	related.Plan.Collection, related.Plan.Output, related.Limits.Rows = "people", "people", 100
	b = h.expect("primary", "assets", "POST", "/queries/snapshots/execute", map[string]any{"token": first.Snapshot.Token, "query": related}, "", 200)
	var people collectionapi.Result
	if json.Unmarshal(b, &people) != nil || len(people.Records) != 2 || people.Records[0].ID != "p1" || people.Records[1].ID != "p2" {
		t.Fatal("historical related selection", string(b))
	}
	// On a fresh current query, revocation at the post-execution authority read
	// must discard the result, even if the first page was already persisted.
	q.Collections[0].Generation = h.ready("primary", "assets", nil).Generation
	q.Collections[1].Generation = h.ready("primary", "people", nil).Generation
	// Return people without a1/a3 filters: p1 and p3 still need two pages.
	q.Plan.Collection, q.Plan.Output, q.Plan.Predicates, q.Plan.AnyOf = "people", "people", nil, nil
	q.Plan.Relations, q.Relationships = []string{"teams"}, q.Relationships[1:2]
	q.Collections = q.Collections[1:3]
	repo, _ := schemapg.New(db, warehouse)
	revoker := &revokingTree{Repository: repo}
	ports, err := lakerecords.NewCollectionAPI(a, h.r, revoker)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ports.StartQuerySnapshot(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "people"}, q)
	if !errors.Is(err, collectionapi.ErrConflict) || result.Page != nil || result.Snapshot != nil || result.Complete || revoker.reads != 2 {
		t.Fatal("post-execution revocation leaked initial answer", result, err, revoker.reads)
	}
	t.Logf("projected=%t: retained first page, whole/empty/aggregate shapes, byte limits, exact historical continuation/count/related output, no extra inference and post-execution authority pass", projected)
}

func decodeInitialSnapshotPage(t *testing.T, b []byte) collectionapi.RecordPage {
	t.Helper()
	var p collectionapi.RecordPage
	var envelope map[string]json.RawMessage
	if json.Unmarshal(b, &p) != nil || json.Unmarshal(b, &envelope) != nil || !p.PageComplete || p.Snapshot == nil || len(p.ExecutedQueries) != 1 || envelope["count"] != nil || envelope["complete"] != nil {
		t.Fatal("invalid initial page envelope", string(b))
	}
	return p
}

func TestLakeSnapshotInitialPageCapacity(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	f.seed("items", map[string]string{"a": `{"n":1}`, "b": `{"n":2}`})
	q := f.query("items", []string{"items"}, nil)
	q.Limits.Rows = 1
	// 126 ordinary cursors leave exactly two slots for one atomic pair.
	var existing collectionapi.RecordPage
	for i := 0; i < 126; i++ {
		b := h.expect("primary", "items", "POST", "/queries/pages/start", q, "", 200)
		if json.Unmarshal(b, &existing) != nil || !existing.HasMore {
			t.Fatal(string(b))
		}
	}
	p := decodeInitialSnapshotPage(t, h.expect("primary", "items", "POST", "/queries/snapshots/start", q, "", 200))
	var states, pins int
	if err := db.QueryRow(`SELECT count(*),count(DISTINCT convert_from(state,'UTF8')::jsonb->>'Pin') FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(&states, &pins); err != nil || states != 128 || pins != 127 {
		t.Fatal("pair quota or shared pin", states, pins, err)
	}
	// Remove only this synthetic child's state to leave one slot, with the
	// parent pin intact. A second two-slot creation must leave no partial row.
	childID := strings.Split(p.NextCursor, ".")[0]
	if _, err := db.Exec(`DELETE FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2 AND convert_from(state,'UTF8')::jsonb->>'ParentID'<>''`, warehouse, childID); err != nil {
		t.Fatal(err)
	}
	h.expect("primary", "items", "POST", "/queries/snapshots/start", q, "", 429)
	if err := db.QueryRow(`SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(&states); err != nil || states != 127 {
		t.Fatal("partial snapshot committed on quota failure", states, err)
	}
	h.expect("primary", "items", "POST", "/queries/pages/continue", map[string]string{"cursor": existing.NextCursor}, "", 200)
	q.Plan.Mode = "count"
	h.expect("primary", "items", "POST", "/queries/snapshots/execute", map[string]any{"token": p.Snapshot.Token, "query": q}, "", 200)
	t.Log("128-state boundary admits parent+child atomically with one shared pin; one remaining slot rejects without partial state; existing reads survive")
}
