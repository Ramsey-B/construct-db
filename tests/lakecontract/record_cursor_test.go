package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemapg"
)

func TestLakeRecordCursor(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated synthetic bucket fixture")
	}
	for _, projected := range []bool{false, true} {
		name := "raw"
		if projected {
			name = "projected"
		}
		t.Run(name, func(t *testing.T) { runRecordCursor(t, projected) })
	}
}

func runRecordCursor(t *testing.T, projected bool) {
	ctx := context.Background()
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
	baseline := treeAnswer(t, h, q, 2, "", "a1", "a3")
	q.Limits.Rows = 1
	decodePage := func(b []byte) collectionapi.RecordPage {
		t.Helper()
		var p collectionapi.RecordPage
		if json.Unmarshal(b, &p) != nil || !p.PageComplete || p.Returned != len(p.Records) || len(p.ExecutedQueries) != 1 || len(p.Collections) == 0 {
			t.Fatal("invalid page", string(b))
		}
		var envelope map[string]json.RawMessage
		_ = json.Unmarshal(b, &envelope)
		if envelope["count"] != nil || envelope["complete"] != nil {
			t.Fatal("page claimed whole-result count/completeness", string(b))
		}
		return p
	}
	start := func(col string, q collectionapi.Query) collectionapi.RecordPage {
		t.Helper()
		return decodePage(h.expect("primary", col, "POST", "/queries/pages/start", q, "", 200))
	}
	resume := func(col, token string) collectionapi.RecordPage {
		t.Helper()
		return decodePage(h.expect("primary", col, "POST", "/queries/pages/continue", map[string]string{"cursor": token}, "", 200))
	}
	first := start("assets", q)
	if !first.HasMore || first.NextCursor == "" || first.Returned != 1 || first.Records[0].ID != "a1" || first.Records[0].Raw != treeAssetRaw || time.Until(first.ExpiresAt) > 5*time.Minute {
		t.Fatal("first page", first)
	}
	legacyJoin := collectionapi.Query{Generation: f.generations["assets"].Generation, RightGeneration: f.generations["people"].Generation, RelationshipRevision: 2, Plan: queryspec.Plan{Collection: "assets", Relation: "owners", Output: "right", Mode: "records"}, Limits: queryspec.Limits{Rows: 2, Bytes: 1 << 20}}
	jp := start("assets", legacyJoin)
	if jp.CursorCollection != "assets" || jp.ExecutedQueries[0].Plan.Collection != "people" || jp.Returned != 2 || !jp.HasMore || jp.Records[0].ID != "p1" || jp.Records[1].ID != "p2" {
		t.Fatal("legacy right-side route/binding", jp)
	}
	if tail := resume(jp.CursorCollection, jp.NextCursor); tail.HasMore || tail.Returned != 1 || tail.Records[0].ID != "p3" {
		t.Fatal("legacy right-side continuation", tail)
	}
	// Question overflow automatically returns a page, not another model proposal.
	plan = q.Plan
	question := collectionapi.QuestionRequest{Question: "Return all matching assets.", Limits: q.Limits}
	for _, v := range q.Collections {
		question.Scope = append(question.Scope, collectionapi.QuestionScope{Collection: v.Collection})
	}
	b := h.metadata("primary", "POST", "questions", question, 200)
	var answer collectionapi.QuestionResult
	if json.Unmarshal(b, &answer) != nil || answer.Status != "answered" || answer.Result != nil || answer.Page == nil || !answer.Page.HasMore || calls != 1 || !reflect.DeepEqual(answer.ExecutedQueries, answer.Page.ExecutedQueries) {
		t.Fatal("question did not fall back without inference", string(b), calls)
	}
	bad := map[string]string{"cursor": first.NextCursor}
	h.expect("other", "assets", "POST", "/queries/pages/continue", bad, "", 410)
	h.expect("primary", "people", "POST", "/queries/pages/continue", bad, "", 410)
	parts := strings.Split(first.NextCursor, ".")
	parts[1] = "YTk5" // change boundary without its MAC
	h.expect("primary", "assets", "POST", "/queries/pages/continue", map[string]string{"cursor": strings.Join(parts, ".")}, "", 400)
	h.expect("primary", "assets", "POST", "/queries/pages/continue", map[string]any{"cursor": first.NextCursor, "limits": q.Limits}, "", 400)
	// The same mutation ledger as the executor test, now through public cursors.
	var after []collectionapi.After
	for _, m := range []acceptanceMutation{h.write("primary", "assets", "a0", treeAssetRaw, false), h.write("primary", "assets", "a1", "", true), h.write("primary", "assets", "a3", `{"members":[],"cost":0}`, false)} {
		after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
	}
	h.ready("primary", "assets", after)
	m := h.write("primary", "teams", "t1", "", true)
	h.ready("primary", "teams", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	h.close()
	h.open() // new API, reader/engine and repository; same durable cursor
	last := resume("assets", first.NextCursor)
	if last.HasMore || last.NextCursor != "" || last.Returned != 1 || last.Records[0] != baseline.Records[1] || !reflect.DeepEqual(last.Collections, first.Collections) || last.ExpiresAt != first.ExpiresAt {
		t.Fatal("restart/write drift", last)
	}
	if again := resume("assets", first.NextCursor); !reflect.DeepEqual(again, last) {
		t.Fatal("retry changed page")
	}
	// Duplicate concurrent continuations are idempotent reads, not consuming a
	// shared mutable offset or creating one database row per page.
	responses := make(chan []byte, 4)
	for i := 0; i < 4; i++ {
		go func() {
			body, _ := json.Marshal(map[string]string{"cursor": first.NextCursor})
			req, _ := http.NewRequest("POST", h.server.URL+"/v2/collections/assets/queries/pages/continue", strings.NewReader(string(body)))
			req.Header.Set("Authorization", "Bearer primary")
			req.Header.Set("Content-Type", "application/json")
			resp, e := h.server.Client().Do(req)
			if e != nil {
				responses <- []byte(e.Error())
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			responses <- b
		}()
	}
	for i := 0; i < 4; i++ {
		if p := decodePage(<-responses); !reflect.DeepEqual(p, last) {
			t.Fatal("concurrent continuation drift", p)
		}
	}
	if p := resume("assets", answer.Page.NextCursor); !reflect.DeepEqual(p.Records, last.Records) || calls != 1 {
		t.Fatal("question continuation inferred or changed data", p, calls)
	}
	// A revocation occurring on the post-execution read must discard all data.
	repo, _ := schemapg.New(db, warehouse)
	revoker := &revokingTree{Repository: repo}
	ports, err := lakerecords.NewCollectionAPI(a, h.r, revoker)
	if err != nil {
		t.Fatal(err)
	}
	p, err := ports.ContinueRecordPage(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "assets"}, first.NextCursor)
	if !errors.Is(err, collectionapi.ErrConflict) || p.PageComplete || len(p.Records) != 0 || revoker.reads != 2 {
		t.Fatal("revocation leaked page", p, err, revoker.reads)
	}
	h.expect("primary", "assets", "POST", "/queries/pages/continue", bad, "", 409)
	// Closing does not require relationship approval, and invalidates replay.
	h.expect("primary", "assets", "POST", "/queries/pages/close", bad, "", 204)
	h.expect("primary", "assets", "POST", "/queries/pages/continue", bad, "", 410)

	f.seed("labels", map[string]string{"A": ` {"v":1} `, "a' OR true --": `{"v":2}`, "e\u0301": `{"v":3}`, "é": `{"v":4}`})
	labels := f.query("labels", []string{"labels"}, nil)
	labels.Plan.Predicates = []queryspec.Predicate{f.pred("labels", `$["v"]`, "gt", "0")}
	labels.Limits = queryspec.Limits{Rows: 2, Bytes: 15}
	page := start("labels", labels)
	ids := []string{}
	for {
		for _, r := range page.Records {
			ids = append(ids, r.ID)
		}
		if !page.HasMore {
			break
		}
		page = resume("labels", page.NextCursor)
	}
	if !reflect.DeepEqual(ids, []string{"A", "a' OR true --", "e\u0301", "é"}) {
		t.Fatal("byte-prefix traversal", ids)
	}
	labels.Limits.Bytes = 1
	h.expect("primary", "labels", "POST", "/queries/pages/start", labels, "", 422)
	labels.Limits.Bytes = 15
	empty := labels
	empty.Plan.Predicates = []queryspec.Predicate{f.pred("labels", `$["v"]`, "gt", "100")}
	if p := start("labels", empty); p.Returned != 0 || p.HasMore || p.NextCursor != "" {
		t.Fatal("empty page", p)
	}
	aggregate := labels
	aggregate.Plan.Mode = "count"
	h.expect("primary", "labels", "POST", "/queries/pages/start", aggregate, "", 400)
	legacy := collectionapi.Query{Generation: f.generations["labels"].Generation, Plan: queryspec.Plan{Collection: "labels", Output: "left", Mode: "records"}, Limits: labels.Limits}
	if p := start("labels", legacy); !p.HasMore || p.ExecutedQueries[0].Plan.Version != queryspec.JoinTreeV1 {
		t.Fatal("legacy canonicalization", p)
	}
	// Fixed expiry is simulated in the fixture control DB, not by changing the
	// product clock/TTL. Restart starts the actual bounded cleanup worker.
	expired := start("labels", labels)
	id := strings.Split(expired.NextCursor, ".")[0]
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND token=(SELECT convert_from(state,'UTF8')::jsonb->>'Pin' FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2)`, warehouse, id)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.record_cursors SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND id=$2`, warehouse, id)
	if err != nil {
		t.Fatal(err)
	}
	h.expect("primary", "labels", "POST", "/queries/pages/continue", map[string]string{"cursor": expired.NextCursor}, "", 410)
	h.close()
	h.open()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var n int
		err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2`, warehouse, id).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("automatic cursor cleanup did not run")
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.expect("primary", "labels", "POST", "/queries/pages/continue", map[string]string{"cursor": expired.NextCursor}, "", 410)
	t.Logf("projected=%t: HTTP cursor replay, writes, reader restart, signed boundary, tenant/route binding, byte prefixes, expiry/cleanup, pre/post revocation and question overflow/continuation pass; model calls=%d (scripted)", projected, calls)
}

func TestLakeRecordCursorCapacity(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated synthetic fixture")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	f.seed("items", map[string]string{"a": `{"n":1}`, "b": `{"n":2}`})
	q := f.query("items", []string{"items"}, nil)
	q.Limits.Rows = 1
	var tokens []string
	for i := 0; i < 128; i++ {
		b := h.expect("primary", "items", "POST", "/queries/pages/start", q, "", 200)
		var p collectionapi.RecordPage
		if json.Unmarshal(b, &p) != nil || !p.HasMore {
			t.Fatal(string(b))
		}
		tokens = append(tokens, p.NextCursor)
	}
	h.expect("primary", "items", "POST", "/queries/pages/start", q, "", 429)
	// Retention-capacity failure must not break admitted reads or unpaged queries.
	h.expect("primary", "items", "POST", "/queries/pages/continue", map[string]string{"cursor": tokens[0]}, "", 200)
	q.Plan.Mode = "count"
	treeAnswer(t, h, q, 2, "")
	for _, token := range tokens {
		h.expect("primary", "items", "POST", "/queries/pages/close", map[string]string{"cursor": token}, "", 204)
	}
	// Cleanup batches are capped at 64. Restarting runs the same autonomous
	// startup sweep, without any endpoint or test-only product cleanup trigger.
	for _, maximum := range []int{64, 0} {
		h.close()
		h.open()
		deadline := time.Now().Add(5 * time.Second)
		for {
			var n int
			if err := db.QueryRow(`SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n <= maximum {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("bounded autonomous cleanup did not drain", n)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	q.Plan.Mode = "records"
	h.expect("primary", "items", "POST", "/queries/pages/start", q, "", 200)
	t.Log("128 retained tenant cursors admitted; next start rejected; admitted continuation/count preserved; bounded automatic cleanup restores capacity")
}
