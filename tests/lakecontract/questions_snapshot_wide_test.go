package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeQuestionSnapshotWide(t *testing.T) {
	for _, width := range []int{96, 192} {
		t.Run(fmt.Sprint(width), func(t *testing.T) { runSnapshotWide(t, width, false) })
	}
}
func TestLakeQuestionSnapshotWideLive(t *testing.T) { runSnapshotWide(t, 192, true) }

func TestLakeFieldRangeIngestion(t *testing.T) {
	for _, width := range []int{512, 2304} {
		t.Run(fmt.Sprint(width), func(t *testing.T) { runSnapshotWide(t, width, false) })
	}
}

func TestLakeFieldRangeIngestionLive(t *testing.T) { runSnapshotWide(t, 2304, true) }

func runSnapshotWide(t *testing.T, width int, live bool) {
	runSnapshotWideLayout(t, width, live, false)
}

func runSnapshotWideLayout(t *testing.T, width int, live, compatibility bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("isolated opt-in synthetic fixture")
	}
	var provider collectionapi.ModelProvider
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		provider = p
		defer p.Client().CloseIdleConnections()
	}
	warehouse, db, _, a, _ := queueFixture(t)
	if compatibility {
		for _, collection := range []string{"assets", "people"} {
			createCompatibilityTable(t, warehouse, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection})
		}
	}
	var plan queryspec.Plan
	calls, maxFields, maxBytes := 0, 0, 0
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		var m collectionapi.QuestionContext
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatal(err)
		}
		n := 0
		hasAsset, hasPeople := false, false
		for _, col := range m.Collections {
			n += len(col.Fields)
			for _, field := range col.Fields {
				if strings.Contains(field.Path, "aNoise") {
					t.Fatal("unrelated wide fields sent to model")
				}
				if col.Collection == "assets" && strings.Contains(field.Path, "zCost") {
					hasAsset = true
				}
				if col.Collection == "people" && field.Path == `$["id"]` {
					hasPeople = true
				}
			}
		}
		if n > maxFields {
			maxFields = n
		}
		if len(body) > maxBytes {
			maxBytes = len(body)
		}
		if n > 16 || len(body) > 32<<10 {
			t.Fatal("metadata grew with object width", n, len(body))
		}
		if live {
			return provider.ProposeStructured(ctx, instructions, body, schema)
		}
		if !hasAsset || !hasPeople {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "fields", "searches": []collectionapi.QuestionFieldLookup{{Collection: "assets", Text: "z", AfterPath: ""}, {Collection: "people", Text: "", AfterPath: ""}}}})
		}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	wideRaw := func(cost any, active bool) string {
		m := map[string]any{"zCost": cost, "zMembers": []map[string]any{{"id": "u1", "active": active}, {"id": "u1", "active": active}}}
		for i := 0; i < width; i++ {
			m[fmt.Sprintf("aNoise%04d", i)] = i
		}
		b, _ := json.Marshal(m)
		return " " + string(b) + " "
	}
	oldA := wideRaw(int64(9007199254740993), true)
	f.seed("assets", map[string]string{"a1": oldA, "a2": wideRaw(7, false)})
	f.seed("people", map[string]string{"p1": ` {"id":"u1","active":true} `, "p2": `{"id":"u1","active":true}`})
	if compatibility {
		assertCompatibilityRanges(t, db, warehouse, 2)
	}
	f.relation("members", "assets", "people", `$["zMembers"][]["id"]`, `$["id"]`, schemacatalog.ElementTupleV1)
	q := f.query("assets", []string{"assets", "people"}, []string{"members"})
	q.Plan.Mode = "count"
	q.Plan.Predicates = []queryspec.Predicate{f.pred("people", `$["active"]`, "eq", "true")}
	if width > 256 {
		current := q
		current.Plan.Mode = "sum"
		current.Plan.SumField = f.fields["assets"][`$["zCost"]`]
		b := h.expect("primary", "assets", "POST", "/queries/execute", current, "", 200)
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || result.Count != 2 || result.Sum == nil || *result.Sum != "9007199254741000" {
			t.Fatal("wide current sum", string(b))
		}
		current = q
		current.Plan.Mode = "records"
		current.Plan.Predicates = append(append([]queryspec.Predicate{}, q.Plan.Predicates...), f.pred("assets", `$["zMembers"][]["active"]`, "eq", "true"))
		b = h.expect("primary", "assets", "POST", "/queries/execute", current, "", 200)
		if json.Unmarshal(b, &result) != nil || result.Count != 1 || len(result.Records) != 1 || result.Records[0].Raw != oldA {
			t.Fatal("wide current correlated raw bytes", string(b))
		}
	}
	start := func() collectionapi.Result {
		b := h.expect("primary", "assets", "POST", "/queries/snapshots/start", q, "", 200)
		var out collectionapi.Result
		if json.Unmarshal(b, &out) != nil || out.Count != 2 || out.Snapshot == nil {
			t.Fatal(string(b))
		}
		return out
	}
	original := start()
	second := start()
	ctx := context.Background()
	var versions, fields, stateBytes int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.history WHERE namespace=$1`, warehouse).Scan(&versions); err != nil || versions != 2 {
		t.Fatal("not shared generations", versions, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.history_fields f JOIN json_schema.history h ON h.id=f.generation_id WHERE h.namespace=$1`, warehouse).Scan(&fields); err != nil {
		t.Fatal(err)
	}
	if fields < width {
		t.Fatal("incomplete historical field inventory", fields)
	}
	if err := db.QueryRowContext(ctx, `SELECT max(octet_length(state)) FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(&stateBytes); err != nil || stateBytes > 16000 {
		t.Fatal("per-query schema copy", stateBytes, err)
	}
	// Source-row counts and field counts are independent: two sessions share the
	// same immutable generation rows, and queries hold no noise fields or examples.
	var embedded int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1 AND (convert_from(state,'UTF8') LIKE '%aNoise%' OR convert_from(state,'UTF8') LIKE '%"examples"%')`, warehouse).Scan(&embedded); err != nil || embedded != 0 {
		t.Fatal("copied schema/examples", embedded, err)
	}
	t.Logf("wide_snapshot width=%d archived_fields=%d shared_generations=%d max_session_bytes=%d", width, fields, versions, stateBytes)
	h.expect("primary", "assets", "POST", "/queries/snapshots/close", map[string]string{"token": second.Snapshot.Token}, "", 204)
	ref := *original.Snapshot
	prior := &collectionapi.QuestionFollowUp{DataPolicy: "previous_snapshot", Query: q, Snapshot: &ref}
	m := h.write("primary", "assets", "a1", wideRaw("now-a-string", false), false)
	d := h.write("primary", "assets", "a2", "", true)
	h.ready("primary", "assets", []collectionapi.After{{RecordID: "a1", OperationID: m.op}, {RecordID: "a2", OperationID: d.op}})
	d = h.write("primary", "people", "p2", "", true)
	h.ready("primary", "people", []collectionapi.After{{RecordID: "p2", OperationID: d.op}})
	h.close()
	h.open()
	repo, _ := schemapg.New(db, warehouse)
	col := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "assets"}
	if width > 2048 {
		if _, err := repo.Load(ctx, col); err != schemacatalog.ErrPagedRequired {
			t.Fatal("whole-profile compatibility load silently truncated", err)
		}
	}
	// Read the full historical inventory in bounded pages after schema replacement.
	cursor := ""
	count := 0
	for pages := 0; pages < (width+64)/16+1; pages++ {
		p, err := repo.SearchGeneration(ctx, col, schemacatalog.Search{Revision: q.Collections[0].Generation, Limit: 16, AfterPath: cursor})
		if err != nil || len(p.Fields) > 16 {
			t.Fatal("historical pagination", err)
		}
		for _, field := range p.Fields {
			if field.Examples != nil {
				t.Fatal("historical examples leaked")
			}
			count++
		}
		if p.NextPath == "" {
			break
		}
		if p.NextPath <= cursor {
			t.Fatal("non-advancing cursor")
		}
		cursor = p.NextPath
	}
	if count != len(f.fields["assets"]) {
		t.Fatal("historical fields truncated", count, len(f.fields["assets"]))
	}
	if _, err := repo.LookupGeneration(ctx, jsonprofile.Collection{TenantID: "other", CollectionID: "assets"}, q.Collections[0].Generation, []string{f.fields["assets"][`$["zCost"]`]}); err != schemacatalog.ErrHistoryExpired {
		t.Fatal("history tenant isolation", err)
	}
	ask := func(name, question string, want int64, sum string, ids ...string) {
		t.Helper()
		calls = 0
		began := time.Now()
		b := h.metadata("primary", "POST", "questions", map[string]any{"question": question, "follow_up": prior}, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != want || len(out.ExecutedQueries) != 1 {
			t.Fatal(name, string(b))
		}
		if sum != "" && (out.Result.Sum == nil || *out.Result.Sum != sum) {
			t.Fatal(name, string(b))
		}
		if ids != nil {
			got := []string{}
			for _, r := range out.Result.Records {
				got = append(got, r.ID)
				if r.ID == "a1" && r.Raw != oldA {
					t.Fatal("old original bytes changed")
				}
			}
			if !reflect.DeepEqual(got, ids) {
				t.Fatal(name, got, ids)
			}
		}
		if out.Result.Snapshot == nil || *out.Result.Snapshot != ref || !reflect.DeepEqual(out.Result.Collections, original.Collections) {
			t.Fatal("changed historical vector/lifetime")
		}
		replay := h.expect("primary", ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": out.ExecutedQueries[0]}, "", 200)
		var r collectionapi.Result
		if json.Unmarshal(replay, &r) != nil {
			t.Fatal(string(replay))
		}
		r.ExecutedQueries = nil
		if !reflect.DeepEqual(r, *out.Result) {
			t.Fatal("historical replay differs")
		}
		t.Logf("wide_snapshot case=%s live=%t exact=true calls=%d elapsed_ms=%d", name, live, calls, time.Since(began).Milliseconds())
	}
	plan = q.Plan
	plan.Mode = "sum"
	plan.SumField = f.fields["assets"][`$["zCost"]`]
	ask("exact-sum", "What is the exact sum of zCost for those assets, counting each asset once?", 2, "9007199254741000")
	plan = q.Plan
	plan.Mode = "records"
	plan.Collection, plan.Output = "people", "people"
	ask("related-people", "Return the original people records connected to those assets through their matching zMembers.", 2, "", "p1", "p2")
	plan = q.Plan
	plan.Mode = "records"
	plan.Predicates = append(append([]queryspec.Predicate{}, q.Plan.Predicates...), f.pred("assets", `$["zMembers"][]["active"]`, "eq", "true"))
	ask("same-member-filter", "Return those assets whose matching zMembers member has active equal to true.", 1, "", "a1")
	t.Logf("wide_snapshot live=%t max_model_fields=%d max_context_bytes=%d", live, maxFields, maxBytes)
	// Simulate expiry of ONLY this fixture's shared metadata and let the existing
	// worker reclaim it. A live current-schema generation is left untouched.
	_, err := db.ExecContext(ctx, `UPDATE json_schema.history SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	before := calls
	h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": prior}, 410)
	if calls != before {
		t.Fatal("expired schema spent inference")
	}
	h.expect("primary", ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": q}, "", 410)
	h.expect("primary", ref.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
	h.close()
	h.open()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var remaining int
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.history WHERE namespace=$1`, warehouse).Scan(&remaining); err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("automatic history cleanup did not run")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err = repo.SearchGeneration(ctx, col, schemacatalog.Search{Revision: q.Collections[0].Generation, Limit: 16}); err != schemacatalog.ErrHistoryExpired {
		t.Fatal("expired history substituted latest", err)
	}
	if _, err = repo.Header(ctx, col); err != nil {
		t.Fatal("cleanup removed current metadata", err)
	}
}
