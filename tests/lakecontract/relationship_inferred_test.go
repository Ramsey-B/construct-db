package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeInferredRelationships(t *testing.T) {
	testLakeInferredRelationships(t, schemacatalog.InferredRelationshipVersion, "testdata/inferred-policy-synthetic-v1.json")
}

func TestLakeFrequencyInferredRelationships(t *testing.T) {
	testLakeInferredRelationships(t, schemacatalog.FrequencyInferredRelationshipVersion, "testdata/inferred-policy-synthetic-v1.json")
}

func TestLakeDirectInferredPolicy(t *testing.T) {
	testLakeInferredRelationships(t, schemacatalog.DirectInferredRelationshipVersion, "policies/direct-association-v1.json")
}

func testLakeInferredRelationships(t *testing.T, version, artifact string) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	b, err := os.ReadFile("../../internal/schemacatalog/" + artifact)
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if json.Unmarshal(b, &policy) != nil || policy.Validate() != nil {
		t.Fatal("policy")
	}
	if artifact == "testdata/inferred-policy-synthetic-v1.json" {
		policy.Version = version
	}
	warehouse, db, _, a, _ := queueFixture(t)
	mode := "count"
	planner := lakeProposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		var meta collectionapi.QuestionContext
		if json.Unmarshal(raw, &meta) != nil {
			return nil, fmt.Errorf("metadata")
		}
		if len(meta.Relations) != 1 || meta.Relations[0].Origin != schemacatalog.AutomaticInferredState || meta.Relations[0].Inference == nil || !meta.Relations[0].Inference.Valid() {
			return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context","clarification":"The inferred relationship is refreshing."}}`), nil
		}
		collection := "items"
		questionMode := mode
		switch {
		case strings.Contains(meta.Question, "material category"):
			collection, questionMode = "category_a", "count"
		case strings.Contains(meta.Question, "UUID singleton"):
			collection, questionMode = "uuid_a", "count"
		case strings.Contains(meta.Question, "scoped integer commerce"):
			collection, questionMode = "integer_scoped_a", "count"
		}
		p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: collection, Output: collection, Mode: questionMode, Relations: []string{meta.Relations[0].ID}}
		if mode == "sum" {
			for _, col := range meta.Collections {
				if col.Collection == "items" {
					for _, f := range col.Fields {
						if f.Path == `$["cost"]` {
							p.SumField = f.ID
						}
					}
				}
			}
		}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": p}})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, inferredPolicy: &policy, planner: planner}
	if version == schemacatalog.FrequencyInferredRelationshipVersion || version == schemacatalog.DirectInferredRelationshipVersion {
		h.automaticScopes = []schemacatalog.IdentityScope{
			{Tenant: "acceptance-primary", ID: "source-a-ids", Members: []schemacatalog.IdentityMember{{Collection: "namespace_a", Path: []string{"q7"}, Type: "string"}, {Collection: "a-reference", Path: []string{"id"}, Type: "string"}}},
			{Tenant: "acceptance-primary", ID: "source-b-ids", Members: []schemacatalog.IdentityMember{{Collection: "namespace_b", Path: []string{"z2"}, Type: "string"}, {Collection: "b-reference", Path: []string{"id"}, Type: "string"}}},
			{Tenant: "acceptance-primary", ID: "integer-ids", Members: []schemacatalog.IdentityMember{{Collection: "integer_scoped_a", Path: []string{"q7"}, Type: "integer"}, {Collection: "integer_scoped_b", Path: []string{"z2"}, Type: "integer"}}},
		}
	}
	h.open()
	defer h.close()
	var after []collectionapi.After
	wantRaw := map[string]string{}
	for i := 0; i < 100; i++ {
		raw := fmt.Sprintf(`{"owner":"account:%03d","cost":%d}`, i, i)
		m := h.write("primary", "items", fmt.Sprint(i), raw, false)
		after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
		if i < 97 {
			wantRaw[fmt.Sprint(i)] = raw
		}
	}
	h.ready("primary", "items", after[:64])
	h.ready("primary", "items", after[64:])
	refs := []string{}
	for i := 0; i < 100; i++ {
		prefix := "account"
		if i >= 97 {
			prefix = "missing"
		}
		refs = append(refs, fmt.Sprintf("%s:%03d", prefix, i))
	}
	raw, _ := json.Marshal(map[string]any{"id": refs})
	m := h.write("primary", "directory", "r", string(raw), false)
	h.ready("primary", "directory", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	// Independent domains: field names and ID-like formatting are not gates.
	shapes := []struct {
		name   string
		values []string
	}{
		{"category", []string{"west", "west", "east", "east"}},
		{"opaque", []string{"person:one"}},
		{"uuid", []string{"c11a2c5e-45ad-4b1b-8429-6f63e43adb17", "f11a2c5e-45ad-4b1b-8429-6f63e43adb18"}},
		{"noise", []string{"active", "inactive"}},
		{"noise_wide", nil},
	}
	for i := 0; i < 32; i++ {
		shapes[len(shapes)-1].values = append(shapes[len(shapes)-1].values, fmt.Sprintf("genuine:%d", i))
	}
	for i := 0; i < 128; i++ {
		shapes[len(shapes)-1].values = append(shapes[len(shapes)-1].values, "unknown")
	}
	if version == schemacatalog.InferredRelationshipVersion {
		shapes = shapes[:len(shapes)-1]
	} else {
		shapes = append(shapes, struct {
			name   string
			values []string
		}{"namespace", []string{"copied-key"}}, struct {
			name   string
			values []string
		}{"integer_scoped", []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"}})
	}
	for _, shape := range shapes {
		for side, field := range []string{"q7", "z2"} {
			col := shape.name + []string{"_a", "_b"}[side]
			var receipts []collectionapi.After
			for i, value := range shape.values {
				raw, _ := json.Marshal(map[string]string{field: value})
				if shape.name == "integer_scoped" {
					raw, _ = json.Marshal(map[string]int{field: i + 1})
				}
				m := h.write("primary", col, fmt.Sprint(i), string(raw), false)
				receipts = append(receipts, collectionapi.After{RecordID: m.id, OperationID: m.op})
				if len(receipts) == 64 {
					h.ready("primary", col, receipts)
					receipts = nil
				}
			}
			h.ready("primary", col, receipts)
		}
	}
	handlers, closeRelationshipReader, err := h.ports.BackgroundAutomationHandlers(h.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeRelationshipReader(); err != nil {
			t.Error("relationship reader close", err)
		}
	}()
	runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers, Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10}, Lease: time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond, CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("runner did not stop")
		}
	}
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	var relation schemacatalog.AutomaticRelationshipRecord
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		page, e := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", "items", "", 32)
		if e != nil {
			t.Fatal(e)
		}
		for _, r := range page.Relations {
			if r.State == schemacatalog.AutomaticInferredState {
				relation = r
			}
		}
		if relation.ID != "" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if relation.ID == "" || relation.Evidence.Exact.MatchedDistinctKeys != 97 {
		t.Fatal("writes failed to produce a 97 percent coverage executable edge", relation)
	}
	for _, shape := range shapes {
		var record schemacatalog.AutomaticRelationshipRecord
		for time.Now().Before(deadline) {
			var payload []byte
			err := db.QueryRowContext(context.Background(), `SELECT payload FROM json_schema.automatic_relationships WHERE namespace=$1 AND tenant='acceptance-primary' AND payload#>>'{evidence,definition,left,collection}'=$2 AND payload#>>'{evidence,definition,right,collection}'=$3 AND state<>'candidate' LIMIT 1`, warehouse, shape.name+"_a", shape.name+"_b").Scan(&payload)
			if err == nil && json.Unmarshal(payload, &record) == nil {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if shape.name == "noise" || shape.name == "noise_wide" || shape.name == "namespace" || version == schemacatalog.DirectInferredRelationshipVersion && shape.name == "opaque" {
			if record.State != schemacatalog.AutomaticInternal {
				t.Fatal("excluded association became usable", shape.name, record)
			}
			if shape.name == "noise_wide" {
				if record.Evidence.Features == nil || record.Evidence.Features.KnownNoiseShare != nil || record.Evidence.Features.PopulationNoise == nil || record.Evidence.Exact.KnownNoise == nil || record.Evidence.Exact.KnownNoise.JoinPairs != "16384" {
					t.Fatal("large-domain frequency evidence absent", record)
				}
			}
			if shape.name == "namespace" && (record.Evidence.Features == nil || record.Evidence.Features.IdentityContext == nil || record.Evidence.Features.IdentityContext.Status != "conflict") {
				t.Fatal("namespace conflict absent", record)
			}
			if shape.name == "opaque" && (len(record.Decision.Reasons) != 1 || record.Decision.Reasons[0] != "low_information_constant") {
				t.Fatal("v3 opaque singleton did not retain an explicit low-information decision", record)
			}
			continue
		}
		page, e := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", shape.name+"_a", "", 32)
		if e != nil || len(page.Relations) != 1 || page.Relations[0].State != schemacatalog.AutomaticInferredState {
			t.Fatal("non-ID/small domain edge missing", shape.name, page, e)
		}
		r := page.Relations[0]
		d := r.Evidence.Definition
		q := collectionapi.Query{Generation: d.Left.Generation, RightGeneration: d.Right.Generation, RelationshipRevision: r.Revision, Plan: queryspec.Plan{Collection: d.Left.Collection, Relation: r.ID, Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
		b := h.expect("primary", d.Left.Collection, "POST", "/queries/execute", q, "", 200)
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || result.Count != int64(len(shape.values)) {
			t.Fatal("distinct parent count", shape.name, string(b))
		}
		if shape.name == "integer_scoped" {
			without, e := h.ports.WithAutomaticRelationships(nil)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = without.Execute(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: d.Left.Collection}, q); !errors.Is(e, collectionapi.ErrConflict) {
				t.Fatal("removed identity scope remained executable", e)
			}
		}
	}
	if version == schemacatalog.DirectInferredRelationshipVersion {
		for _, tc := range []struct {
			question, left, right string
			count                 int64
		}{
			{"How many material category records have a matching category association?", "category_a", "category_b", 4},
			{"How many UUID singleton identifier records have a matching reference?", "uuid_a", "uuid_b", 2},
			{"How many scoped integer commerce records have a matching scoped integer reference?", "integer_scoped_a", "integer_scoped_b", 16},
		} {
			b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: tc.question, Scope: []collectionapi.QuestionScope{{Collection: tc.left}, {Collection: tc.right}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
			var got collectionapi.QuestionResult
			if json.Unmarshal(b, &got) != nil || got.Status != "answered" || got.Result == nil || got.Result.Count != tc.count || len(got.SelectedRelationships) != 1 || got.SelectedRelationships[0].Inference == nil || got.SelectedRelationships[0].Inference.PolicyDigest != policy.Digest() || len(got.ExecutedQueries) != 1 {
				t.Fatal("v3 family question", tc.question, string(b))
			}
			assertQuestionReplay(t, h, got)
		}
		b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: "How many opaque one-value constants match?", Scope: []collectionapi.QuestionScope{{Collection: "opaque_a"}, {Collection: "opaque_b"}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
		var refused collectionapi.QuestionResult
		if json.Unmarshal(b, &refused) != nil || refused.Status != "abstained" || refused.Result != nil || refused.Reason != "insufficient_context" {
			t.Fatal("v3 low-information constant question did not refuse", string(b))
		}
	}
	query := func(want int64, sum string) collectionapi.QuestionResult {
		t.Helper()
		b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: "Return the requested items connected to the directory", Scope: []collectionapi.QuestionScope{{Collection: "items"}, {Collection: "directory"}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || out.Status != "answered" || out.Result == nil || out.Result.Count != want || sum != "" && (out.Result.Sum == nil || *out.Result.Sum != sum) || len(out.SelectedRelationships) != 1 || out.SelectedRelationships[0].Origin != schemacatalog.AutomaticInferredState || out.SelectedRelationships[0].Inference.PolicyDigest != policy.Digest() {
			t.Fatal(string(b))
		}
		assertQuestionReplay(t, h, out)
		return out
	}
	query(97, "")
	mode = "sum"
	query(97, "4656")
	mode = "records"
	out := query(97, "")
	if len(out.Result.Records) != 97 {
		t.Fatal("raw count")
	}
	for _, r := range out.Result.Records {
		if wantRaw[r.ID] != r.Raw {
			t.Fatal("raw bytes", r)
		}
	}

	// Keep foreground questions running while compatible replacement/delete
	// publications cause the background worker to refresh the inferred edge. Every
	// accepted answer must match one committed cut; an explicit refusal is visible,
	// never converted into a stale count. The edge ID remains stable while its
	// revision and source-bound evidence advance.
	mode = "count"
	readCtx, stopReads := context.WithCancel(context.Background())
	type concurrentRead struct {
		count   int64
		refused bool
		err     error
	}
	// One request every 250ms keeps reads present throughout both refreshes while
	// bounding the in-memory transcript even at the full refresh deadline.
	reads := make(chan concurrentRead, 512)
	readURL := h.server.URL
	var readWG sync.WaitGroup
	readWG.Add(1)
	go func() {
		defer readWG.Done()
		for {
			reply := followupLoadRequest(readCtx, readURL, collectionapi.QuestionRequest{Question: "Return the requested items connected to the directory", Scope: []collectionapi.QuestionScope{{Collection: "items"}, {Collection: "directory"}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}})
			if reply.err != nil {
				if readCtx.Err() != nil {
					return
				}
				reads <- concurrentRead{err: reply.err}
				return
			}
			var answer collectionapi.QuestionResult
			if reply.status != 200 || json.Unmarshal(reply.body, &answer) != nil {
				reads <- concurrentRead{err: fmt.Errorf("status=%d body=%s", reply.status, reply.body)}
				return
			}
			if answer.Status == "abstained" && answer.Reason == "insufficient_context" && answer.Result == nil {
				reads <- concurrentRead{refused: true}
			} else if answer.Status != "answered" || answer.Result == nil || len(answer.SelectedRelationships) != 1 {
				reads <- concurrentRead{err: fmt.Errorf("status=%d body=%s", reply.status, reply.body)}
				return
			} else {
				reads <- concurrentRead{count: answer.Result.Count}
			}
			select {
			case <-readCtx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
		}
	}()
	defer func() {
		stopReads()
		readWG.Wait()
	}()
	// Ensure at least one foreground answer precedes the first mutation.
	first := <-reads
	if first.err != nil || first.refused || first.count != 97 {
		t.Fatal("initial concurrent inferred read", first)
	}
	readCounts := map[int64]int{97: 1}
	refusals := 0
	acceptRead := func(read concurrentRead) {
		t.Helper()
		if read.err != nil {
			t.Fatal("concurrent inferred read", read.err)
		}
		if read.refused {
			refusals++
			return
		}
		if read.count != 97 && read.count != 96 && read.count != 95 {
			t.Fatal("answer did not match a committed mutation cut", read.count)
		}
		readCounts[read.count]++
	}
	refresh := func(g collectionapi.Schema, previous schemacatalog.AutomaticRelationshipRecord) schemacatalog.AutomaticRelationshipRecord {
		t.Helper()
		wantSource := g.Source
		if g.CatalogSource != "" {
			wantSource = g.CatalogSource
		}
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			page, err := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", "items", "", 32)
			if err != nil {
				t.Fatal(err)
			}
			for _, current := range page.Relations {
				if current.ID != previous.ID || current.State != schemacatalog.AutomaticInferredState || current.Evidence.Inference == nil {
					continue
				}
				measurement := current.Evidence.Inference.Measurement
				observed := measurement.LeftSource
				if current.Evidence.Definition.Right.Collection == "items" {
					observed = measurement.RightSource
				}
				if current.Revision > previous.Revision && observed == wantSource {
					return current
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("inferred edge did not refresh to current source", previous.ID, previous.Revision, wantSource)
		return schemacatalog.AutomaticRelationshipRecord{}
	}

	m = h.write("primary", "items", "0", `{"owner":"absent","cost":0}`, false)
	itemGeneration := h.ready("primary", "items", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	relation = refresh(itemGeneration, relation)
	query(96, "")
	m = h.write("primary", "items", "1", "", true)
	itemGeneration = h.ready("primary", "items", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	relation = refresh(itemGeneration, relation)
	query(95, "")
	// Observe the same foreground stream recover after the final refresh. During
	// the short invalidation window an explicit insufficient-context refusal is
	// acceptable; an old or invented count is not.
	readDeadline := time.NewTimer(10 * time.Second)
	for readCounts[95] == 0 {
		select {
		case read := <-reads:
			acceptRead(read)
		case <-readDeadline.C:
			t.Fatal("foreground reads did not recover after inferred refresh", readCounts, refusals)
		}
	}
	if !readDeadline.Stop() {
		select {
		case <-readDeadline.C:
		default:
		}
	}
	stopReads()
	readWG.Wait()
	close(reads)
	for read := range reads {
		acceptRead(read)
	}
	if readCounts[97] == 0 || readCounts[96]+readCounts[95] == 0 {
		t.Fatal("foreground reads did not span inferred refresh", readCounts)
	}
	stop()
	stop = nil
	h.close()
	h.open()
	out = query(95, "")
	pageQuery := out.ExecutedQueries[0]
	pageQuery.Plan.Mode = "records"
	pageQuery.Limits.Rows = 1
	b = h.expect("primary", "items", "POST", "/queries/pages/start", pageQuery, "", 200)
	var retained collectionapi.RecordPage
	if json.Unmarshal(b, &retained) != nil || !retained.HasMore || retained.NextCursor == "" {
		t.Fatal("missing inferred page cursor", string(b))
	}
	// Persisted hypotheses cannot silently outlive disabled or changed policy.
	for _, configured := range []*schemacatalog.InferredPolicy{nil, func() *schemacatalog.InferredPolicy { p := policy; p.MinimumScore += 0.01; return &p }()} {
		h.close()
		h.inferredPolicy = configured
		h.open()
		h.expect("primary", "items", "POST", "/queries/execute", out.ExecutedQueries[0], "", 409)
		h.expect("primary", "items", "POST", "/queries/pages/continue", map[string]string{"cursor": retained.NextCursor}, "", 409)
		page, e := h.ports.Relations(context.Background(), "acceptance-primary", schemacatalog.RelationSearch{Collection: "items", State: "approved", Limit: 1})
		if e != nil || len(page.Relations) != 0 {
			t.Fatal("disabled or mismatched inferred policy leaked into planner navigation", page, e)
		}
	}
	h.close()
	h.inferredPolicy = &policy
	h.open()
	h.expect("primary", "items", "POST", "/queries/pages/continue", map[string]string{"cursor": retained.NextCursor}, "", 200)
	// Durable user revocation overrides the inferred record and survives restart.
	h.metadata("primary", "POST", "relationships/"+relation.ID+"/revoke", schemacatalog.RevisionRequest{ExpectedRevision: relation.Revision}, 200)
	h.expect("primary", "items", "POST", "/queries/execute", out.ExecutedQueries[0], "", 409)
	h.expect("primary", "items", "POST", "/queries/pages/continue", map[string]string{"cursor": retained.NextCursor}, "", 409)
	h.close()
	h.open()
	h.expect("primary", "items", "POST", "/queries/execute", out.ExecutedQueries[0], "", 409)
	t.Logf("writes alone -> differently named 97 percent coverage inferred array edge -> scripted NL count/sum/raw + exact replays; replacement/delete refreshed stable edge during foreground reads=%v explicit_refresh_refusals=%d; restart and durable user revocation", readCounts, refusals)
}
