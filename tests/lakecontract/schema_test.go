package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// No hand-populated QueryCatalog: JSON publication -> automatic inference ->
// durable generation -> inferred field IDs -> protected bucket query.
func TestLakeAutomaticSchemaQuery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, store, a, c := queueFixture(t)
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	source, err := lakerecords.NewSchemaSource(r)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	newService := func() *schemacatalog.Service {
		t.Helper()
		s, e := schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	start := func() func() {
		worker, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- newService().Run(worker, 50*time.Millisecond, func(_ jsonprofile.Collection, e error) {
				if !errors.Is(e, context.Canceled) {
					t.Log("inference retry:", e)
				}
			})
		}()
		return func() {
			cancel()
			select {
			case <-done:
			case <-time.After(50 * time.Second):
				t.Fatal("schema worker did not stop")
			}
		}
	}
	raw1 := " {\n\"name\":\"one\",\"items\":[{\"name\":\"tool\",\"version\":\"1\"}],\"retire\":true,\"n\":9007199254740993}\n"
	raw2 := `{"name":"two","items":[{"name":"tool","version":"2"},{"name":"other","version":"1"}],"nullable":null}`
	w1 := newQueueWrite(t, a, c, "one", raw1)
	w2 := newQueueWrite(t, a, c, "two", raw2)
	publishQueue(t, a, w1, w2)
	// Simulate an existing v1 row without numeric evidence. New catalog inference
	// must rebuild evidence from raw JSON, not require rewriting stored records.
	legacy, err := store.Get(ctx, w1.Key)
	if err != nil {
		t.Fatal(err)
	}
	legacy.Profile.Version = jsonprofile.LegacyVersion
	for i := range legacy.Profile.Fields {
		legacy.Profile.Fields[i].NumberKinds = nil
		legacy.Profile.Fields[i].Cardinality = jsonprofile.Cardinality{}
	}
	encoded, err := json.Marshal(legacy.Profile)
	if err != nil {
		t.Fatal(err)
	}
	legacyDB, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = legacyDB.ExecContext(ctx, "UPDATE "+batchState(t, warehouse).table+" SET profile_json=? WHERE record_id=?", encoded, w1.Key.RecordID)
	if err == nil {
		// v2 rows keep numeric evidence but predate cardinality provenance.
		// Reading either historical row version must not require raw rewrites.
		numeric, e := store.Get(ctx, w2.Key)
		if e != nil {
			t.Fatal(e)
		}
		numeric.Profile.Version = jsonprofile.NumericVersion
		for i := range numeric.Profile.Fields {
			numeric.Profile.Fields[i].Cardinality = jsonprofile.Cardinality{}
		}
		old, e := json.Marshal(numeric.Profile)
		if e != nil {
			t.Fatal(e)
		}
		_, err = legacyDB.ExecContext(ctx, "UPDATE "+batchState(t, warehouse).table+" SET profile_json=? WHERE record_id=?", old, w2.Key.RecordID)
	}
	legacyDB.Close()
	if err != nil {
		t.Fatal(err)
	}
	stop := start()
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	waitSchema := func() schemacatalog.Generation {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			cut, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if e != nil {
				t.Fatal(e)
			}
			id, e := cut.SchemaIdentity(c.CollectionID)
			if e != nil {
				t.Fatal(e)
			}
			if e = r.ReleaseCut(ctx, cut); e != nil {
				t.Fatal(e)
			}
			g, e := repo.Load(ctx, c)
			if e == nil && g.Require(id) == nil {
				return g
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("schema did not automatically catch up")
		return schemacatalog.Generation{}
	}
	field := func(g schemacatalog.Generation, path string) jsonprofile.Field {
		t.Helper()
		for _, f := range g.Profile.Fields {
			if f.Path == path {
				return f
			}
		}
		t.Fatalf("missing inferred field %s", path)
		return jsonprofile.Field{}
	}
	g := waitSchema()
	if g.Profile.RecordsProfiled != 2 {
		t.Fatal(g)
	}
	name := field(g, `$["items"][]["name"]`)
	version := field(g, `$["items"][]["version"]`)
	if name.Documents != 2 || name.Occurrences != 3 || name.Types["string"] != 3 {
		t.Fatal("wrong inferred counts", name)
	}
	if field(g, `$["nullable"]`).Types["null"] != 1 || field(g, `$["n"]`).Types["number"] != 1 {
		t.Fatal("null/large number inference")
	}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records", Predicates: []lakerecords.QueryPredicate{lakeEq("left", name.ID, `"tool"`), lakeEq("left", version.ID, `"1"`)}}
	execute := func(p lakerecords.QueryPlan) (lakerecords.QueryResult, error) {
		t.Helper()
		cut, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer r.ReleaseCut(ctx, cut)
		return r.ExecuteInferred(ctx, cut, repo, p, lakerecords.QueryLimits{Rows: 10, Bytes: 8192})
	}
	got, err := execute(plan)
	if err != nil || !got.Complete || got.Count != 1 || len(got.Records) != 1 || got.Records[0].ID != "one" || got.Records[0].Raw != raw1 {
		t.Fatalf("inferred same-element query: %+v %v", got, err)
	}
	plan.Mode = "count"
	got, err = execute(plan)
	if err != nil || got.Count != 1 {
		t.Fatal(got, err)
	}
	numeric := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records", Predicates: []lakerecords.QueryPredicate{lakeEq("left", field(g, `$["n"]`).ID, "9007199254740993")}}
	got, err = execute(numeric)
	if err != nil || got.Count != 1 || len(got.Records) != 1 || got.Records[0].Raw != raw1 {
		t.Fatalf("v1 stored row with v2 inferred numeric authority: %+v %v", got, err)
	}
	// Stop inference, not publication: compatible data must remain queryable.
	stop()
	stop = nil
	replacement := newQueueWrite(t, a, c, "one", `{"name":"replacement","items":[{"name":"tool","version":"3"}]}`)
	deletion := newQueueWrite(t, a, c, "two", "")
	deletion.Delete = true
	publishQueue(t, a, replacement, deletion)
	if got, err = execute(plan); err != nil || !got.Complete || got.Count != 0 {
		t.Fatal("compatible new data waited for inference", got, err)
	}
	// New repository/service instances simulate application restart. Enrollment
	// already exists; no inference trigger or caller schema is supplied.
	repo, err = schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	stop = start()
	g2 := waitSchema()
	if g2.Revision <= g.Revision || g2.Profile.RecordsProfiled != 1 {
		t.Fatal(g2)
	}
	for _, f := range g2.Profile.Fields {
		if f.Path == `$["retire"]` || f.Path == `$["nullable"]` || f.Path == `$["n"]` {
			t.Fatal("retired field retained", f)
		}
	}
	if field(g2, `$["items"][]["name"]`).ID != name.ID {
		t.Fatal("unstable field ID")
	}
	got, err = execute(plan)
	if err != nil || !got.Complete || got.Count != 0 {
		t.Fatal(got, err)
	}
	plan.Predicates[1] = lakeEq("left", version.ID, `"3"`)
	plan.Mode = "records"
	got, err = execute(plan)
	if err != nil || got.Count != 1 || got.Records[0].Raw != string(replacement.Raw) {
		t.Fatal(got, err)
	}
	// Atomic repository CAS and full tenant identity survive a new repository.
	if _, err = repo.Replace(ctx, g.Revision, g.Profile); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale catalog overwrite", err)
	}
	other := c
	other.TenantID = "other"
	if _, err = repo.Load(ctx, other); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("tenant leak", err)
	}
	stop()
	stop = nil
	last := newQueueWrite(t, a, c, "one", "")
	last.Delete = true
	publishQueue(t, a, last)
	stop = start()
	g3 := waitSchema()
	if g3.Profile.RecordsProfiled != 0 || len(g3.Profile.Fields) != 0 {
		t.Fatal("all-deleted schema", g3)
	}
	plan.Predicates = nil
	plan.Mode = "count"
	got, err = execute(plan)
	if err != nil || !got.Complete || got.Count != 0 {
		t.Fatal(got, err)
	}
	t.Logf("automatic schema generations %d -> %d -> %d; exact raw, correlated arrays, stale refusal, replacement, delete, restart passed", g.Revision, g2.Revision, g3.Revision)
}

func TestLakeSchemaIncompleteRefuses(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	source, err := lakerecords.NewSchemaSource(r)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"a.b":{"[]":"x"},"batches":[{"parts":[{"name":"p","version":"1"}]}]}`), newQueueWrite(t, a, c, "b", `{"a.b":{"[]":"y"},"batches":[{"parts":[{"name":"p","version":"2"},{"name":"q","version":"1"}]}]}`))
	limits := jsonprofile.DefaultLimits()
	limits.Records = 1
	svc, err := schemacatalog.New(source, repo, limits)
	if err != nil {
		t.Fatal(err)
	}
	g, err := svc.Refresh(ctx, c)
	if err != nil || g.Profile.Complete {
		t.Fatal("bounded scan pretended complete", g, err)
	}
	cut, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.ReleaseCut(ctx, cut)
	p := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}
	budget := lakerecords.QueryLimits{Rows: 10, Bytes: 4096}
	if _, err = r.ExecuteInferred(ctx, cut, repo, p, budget); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("partial schema authorized even unfiltered count", err)
	}
	// Changing configured profiling capacity reprocesses the same immutable cut.
	svc, err = schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	g, err = svc.Refresh(ctx, c)
	for i := 0; errors.Is(err, schemacatalog.ErrPending) && i < 16; i++ {
		g, err = svc.Refresh(ctx, c)
	}
	if err != nil || !g.Profile.Complete || g.Profile.RecordsProfiled != 2 {
		t.Fatal(g, err)
	}
	// The worker returns a header, not a whole schema. This small regression's
	// direct-oracle construction explicitly uses the compatibility load port.
	g, err = repo.Load(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	for _, f := range g.Profile.Fields {
		ids[f.Path] = f.ID
	}
	p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", ids[`$["batches"][]["parts"][]["name"]`], `"p"`), lakeEq("left", ids[`$["batches"][]["parts"][]["version"]`], `"1"`)}
	got, err := r.ExecuteInferred(ctx, cut, repo, p, budget)
	if err != nil || !got.Complete || got.Count != 1 {
		t.Fatal("inferred nested correlation", got, err)
	}
	p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", ids[`$["a.b"]["[]"]`], `"x"`)}
	got, err = r.ExecuteInferred(ctx, cut, repo, p, budget)
	if err != nil || got.Count != 1 {
		t.Fatal("literal keys reinterpreted", got, err)
	}
	p.Predicates[0].Field = "caller-invented-path"
	if _, err = r.ExecuteInferred(ctx, cut, repo, p, budget); !errors.Is(err, lakerecords.ErrQueryPlan) {
		t.Fatal("uninferred field accepted", err)
	}
}
