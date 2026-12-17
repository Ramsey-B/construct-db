package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestConjunctionKeyContract(t *testing.T) {
	x := conjunctionKeys("ns", "a", []string{"title"}, []string{"loanState", "title"})
	if !reflect.DeepEqual(x, conjunctionKeys("ns", "a", []string{"title", "title"}, []string{"TITLE", "LOANSTATE"})) {
		t.Fatal("normalization/dedup")
	}
	for _, y := range [][]string{conjunctionKeys("ns", "b", []string{"title"}, []string{"loanState", "title"}), conjunctionKeys("other", "a", []string{"title"}, []string{"loanState", "title"}), conjunctionKeys("ns", "a", []string{"loanstate"}, []string{"title"})} {
		if reflect.DeepEqual(x, y) {
			t.Fatal("scope or term/leaf domains collide")
		}
	}
	s := jsonprofile.Summary{Version: jsonprofile.Version, Complete: true, Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: "c"}}, Fields: []jsonprofile.Field{{Path: `$["items"][]["literal.dot"]`}, {Path: `$["requestedTitle"]`}}}
	keys, e := catalogConjunctionKeys("ns", "a", s)
	if e != nil || len(keys) > catalogSearchTerms+64 {
		t.Fatal(keys, e)
	}
	for _, key := range keys {
		if key == conjunctionKeys("ns", "a", nil, []string{"title"})[0] {
			t.Fatal("component mistaken for actual leaf")
		}
	}
	if _, e = catalogConjunctionKeys("ns", "other", s); e == nil {
		t.Fatal("foreign summary")
	}
}

func TestComposeConjunctionSaturation(t *testing.T) {
	if os.Getenv("FILEPLANE_CONJUNCTION") != "1" {
		t.Skip("explicit local saturation qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	p, e := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if e != nil {
		t.Fatal(e)
	}
	defer p.DB.Close()
	q, e := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if e != nil {
		t.Fatal(e)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	l.must(p.Bootstrap(ctx))
	f := loadPressureFixture(t)
	fields := pressureFields(t, f)
	var relations []CollectionRelation
	for _, r := range f.Relationships {
		relations = append(relations, pressureRelation(t, fields, r))
	}
	report := map[string]any{"profile": "conjunction-saturation-v1", "model_calls": 0, "scale_qualified": false, "fixture_sha256": pressureFixtureDigest}
	defer func() { report["passed"] = !t.Failed(); t.Logf("CONJUNCTION_EVIDENCE %s", mustJSON(report)) }()
	var ladder []map[string]any
	rungs := []int{128, 192, 384}
	// The retained larger attempt exposes the separate per-slice profiling
	// fanout admission limit. Keep it reproducible, not relabeled as a pass.
	if os.Getenv("FILEPLANE_CONJUNCTION_LARGE") == "1" {
		rungs = append(rungs, 1024)
	}
	report["large_populated_rung_enabled"] = os.Getenv("FILEPLANE_CONJUNCTION_LARGE") == "1"
	for _, noise := range rungs {
		ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
		raw := pressurePopulate(l, ns, f, noise)
		terms, _ := requiredFieldTerms([]string{"title", "loanState"})
		probes := map[string]int{}
		for _, term := range terms {
			rows, e := p.DB.QueryContext(ctx, catalogTermProbeSQL, ns, catalogHash("a"), term)
			l.must(e)
			for rows.Next() {
				var key string
				l.must(rows.Scan(&key))
				probes[term]++
			}
			l.must(rows.Err())
			rows.Close()
			if noise >= 192 && probes[term] != 65 {
				t.Fatal("not all lexical anchors saturated", term, probes)
			}
		}
		_, oldErr := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: terms})
		if noise >= 192 && !errors.Is(oldErr, ErrCatalogSearchBroad) {
			t.Fatal("legacy saturation not reproduced", noise, oldErr)
		}
		start := time.Now()
		out, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: terms, RequiredFields: []string{"title", "loanState"}})
		l.must(e)
		if len(out.Candidates) != 1 || out.Candidates[0].Collection != "c201" || !out.LiveCoverageComplete {
			t.Fatal("selective conjunction", out)
		}
		if noise >= 192 && (out.Work.IntersectionQueries != 1 || out.Work.IntersectionRows != 1 || out.Work.SchemasExamined != 1) {
			t.Fatal("native path not exercised", out.Work)
		}
		row := map[string]any{"populated_collections": 6 + noise, "legacy_refused": oldErr != nil, "lexical_probe_rows": probes, "work": out.Work, "search_ms": time.Since(start).Milliseconds()}
		ladder = append(ladder, row)
		report["populated_ladder"] = ladder
		for _, tc := range f.Cases[2:4] {
			gold := pressureGolden(t, fields, relations, tc)
			provider := comparedTestProvider{fields: func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
				return []byte(`{"status":"search","fields":["title","loanState"]}`), nil
			}, compare: func(_ context.Context, _ string, c ComparisonContext) ([]byte, error) {
				if len(c.Candidates) != 1 || c.Candidates[0] != "c201" {
					t.Fatal("wrong schema")
				}
				target, operation := "c202", "records"
				if gold.Result == "left_count" {
					target, operation = "c201", "count"
				}
				return json.Marshal(CollectionIntent{Status: "ready", OutputRequest: tc.Question, FilterCollection: "c201", OutputCollection: target, Relation: gold.Relation, Operation: operation, Predicates: gold.Predicates})
			}}
			plan, e := p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, provider)
			l.must(e)
			if !pressurePlansEqual(plan.proposal, gold) {
				t.Fatal("query semantics changed")
			}
			a, e := p.PrepareDiscoveredQuery(ctx, "conjunction-"+tc.ID, plan)
			l.must(e)
			result, e := p.ExecuteCollectionQuery(ctx, q, a)
			l.must(e)
			l.must(p.ReleasePin(ctx, ns, "conjunction-"+tc.ID))
			if !pressureResultMatches(tc, plan.relation, result, raw) {
				t.Fatal("incorrect exact result", tc.ID)
			}
		}
		row["exact_scripted_answers"] = 2
		if noise == 192 {
			qualifyConjunctionLifecycle(l, ns, terms, out.PublishedView)
		}
	}
	qualifyConjunctionMetadataGrowth(l, report)
}

func qualifyConjunctionLifecycle(l *live, ns string, terms []string, view string) {
	p, ctx := l.p, l.ctx
	search := func() (*CatalogSearchResult, error) {
		return p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: terms, RequiredFields: []string{"title", "loanState"}, PublishedView: view})
	}
	key := catalogHash("a", "c201")
	// Simulated upgrade: absence of derived keys cannot become a false empty set.
	_, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_published SET conjunction_keys=NULL WHERE namespace=$1 AND collection_key=$2`, ns, key)
	l.must(e)
	if _, e = search(); !errors.Is(e, ErrCatalogSearchIncomplete) {
		l.t.Fatal("partial index admitted", e)
	}
	worked, e := p.catalogStep(ctx, ns, nil)
	l.must(e)
	if !worked {
		l.t.Fatal("automatic backfill idle")
	}
	out, e := search()
	l.must(e)
	if len(out.Candidates) != 1 {
		l.t.Fatal("backfill changed view or lost target")
	}
	// Transaction-local exactness settings must override a fuzzy session default.
	tx, e := p.DB.BeginTx(ctx, nil)
	l.must(e)
	_, e = tx.ExecContext(ctx, `SELECT set_config('gin_fuzzy_search_limit','1',true)`)
	l.must(e)
	var work CatalogSearchWork
	keys, e := searchCatalogConjunction(ctx, tx, ns, "a", terms, []string{"title", "loanState"}, &work)
	l.must(e)
	var fuzzy string
	l.must(tx.QueryRowContext(ctx, `SHOW gin_fuzzy_search_limit`).Scan(&fuzzy))
	if fuzzy != "0" || len(keys) != 1 || keys[0] != key {
		l.t.Fatal("approximate index path", fuzzy, keys)
	}
	l.must(tx.Rollback())
	// Match set empty versus broad is explicit, never partial success.
	for _, tc := range []struct {
		leaves []string
		broad  bool
	}{{[]string{"title", "loanState", "missing"}, false}, {[]string{"id"}, true}} {
		tx, e := p.DB.BeginTx(ctx, nil)
		l.must(e)
		var w CatalogSearchWork
		keys, e := searchCatalogConjunction(ctx, tx, ns, "a", nil, tc.leaves, &w)
		l.must(tx.Rollback())
		if tc.broad {
			if !errors.Is(e, ErrCatalogSearchBroad) {
				l.t.Fatal("broad intersection admitted", e)
			}
		} else {
			l.must(e)
			if len(keys) != 0 {
				l.t.Fatal("false positive")
			}
		}
	}
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_heads SET revision=revision+1 WHERE namespace=$1 AND tenant_key=$2`, ns, catalogHash("a"))
	l.must(e)
	if _, e = search(); !errors.Is(e, ErrCatalogView) {
		l.t.Fatal("stale fallback view", e)
	}
	// Publication must update the derived index atomically, preserve value-only
	// no-op behavior, and remove leaves rather than accumulating stale keys.
	var encoded []byte
	l.must(p.DB.QueryRowContext(ctx, `SELECT summary FROM qualification.file_catalog_published WHERE namespace=$1 AND collection_key=$2`, ns, key).Scan(&encoded))
	var summary jsonprofile.Summary
	l.must(json.Unmarshal(encoded, &summary))
	var before, after string
	l.must(p.DB.QueryRowContext(ctx, `SELECT xmin::text FROM qualification.file_catalog_published WHERE namespace=$1 AND collection_key=$2`, ns, key).Scan(&before))
	summary.Fields[0].Documents++
	tx, e = p.DB.BeginTx(ctx, nil)
	l.must(e)
	l.must(publishCatalogCard(ctx, tx, ns, key, "a", summary))
	l.must(tx.Commit())
	l.must(p.DB.QueryRowContext(ctx, `SELECT xmin::text FROM qualification.file_catalog_published WHERE namespace=$1 AND collection_key=$2`, ns, key).Scan(&after))
	if before != after {
		l.t.Fatal("value-only observation rewrote native index")
	}
	var retained []jsonprofile.Field
	for _, field := range summary.Fields {
		name, _ := catalogLeafName(field.Path)
		if name != "loanState" {
			retained = append(retained, field)
		}
	}
	summary.Fields = retained
	tx, e = p.DB.BeginTx(ctx, nil)
	l.must(e)
	l.must(publishCatalogCard(ctx, tx, ns, key, "a", summary))
	l.must(tx.Rollback())
	for _, commit := range []bool{false, true} {
		if commit {
			tx, e = p.DB.BeginTx(ctx, nil)
			l.must(e)
			l.must(publishCatalogCard(ctx, tx, ns, key, "a", summary))
			l.must(tx.Commit())
		}
		tx, e = p.DB.BeginTx(ctx, nil)
		l.must(e)
		var w CatalogSearchWork
		keys, e := searchCatalogConjunction(ctx, tx, ns, "a", terms, []string{"title", "loanState"}, &w)
		l.must(e)
		l.must(tx.Rollback())
		want := 1
		if commit {
			want = 0
		}
		if len(keys) != want {
			l.t.Fatal("index/summary publication not atomic", commit, keys)
		}
	}
}

// Synthetic metadata-only load, separate from the populated ladder above.
// Native PostgreSQL plans/buffers expose work hidden by the application LIMIT.
func qualifyConjunctionMetadataGrowth(l *live, report map[string]any) {
	p, ctx := l.p, l.ctx
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	_, e := p.CreateCollectionDomain(ctx, ns, []string{"a"}, 0)
	l.must(e)
	var ladder []map[string]any
	report["metadata_only_ladder"] = ladder
	previous := 0
	for _, n := range []int{1000, 10000, 100000} {
		tx, e := p.DB.BeginTx(ctx, nil)
		l.must(e)
		_, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_collections SELECT $1,lpad(to_hex(i),64,'0'),$2,'a','metadata-'||i FROM generate_series($3::int,$4::int) g(i)`, ns, catalogHash("a"), previous+1, n)
		l.must(e)
		// Half have each exact leaf, only the last inserted row at each rung has
		// both. A decoy term with the same component cannot satisfy a leaf key.
		left := conjunctionKeys(ns, "a", []string{"title", "loan", "state"}, []string{"title"})
		right := conjunctionKeys(ns, "a", []string{"title", "loan", "state"}, []string{"requestedTitle", "loanState"})
		both := conjunctionKeys(ns, "a", []string{"title", "loan", "state"}, []string{"title", "loanState"})
		_, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_published(namespace,collection_key,tenant_key,tenant,collection,generation,incarnation,structural_hash,summary,conjunction_keys)
 SELECT $1,lpad(to_hex(i),64,'0'),$2,'a','metadata-'||i,1,gen_random_uuid(),'metadata-only','{}'::jsonb,CASE WHEN i=$4 THEN $7::text[] WHEN i%2=0 THEN $5::text[] ELSE $6::text[] END FROM generate_series($3::int,$4::int) g(i)`, ns, catalogHash("a"), previous+1, n, left, right, both)
		l.must(e)
		l.must(tx.Commit())
		previous = n
		_, e = p.DB.ExecContext(ctx, `ANALYZE qualification.file_catalog_published`)
		l.must(e)
		tx, e = p.DB.BeginTx(ctx, nil)
		l.must(e)
		_, e = tx.ExecContext(ctx, `SELECT set_config('statement_timeout','2000',true),set_config('gin_fuzzy_search_limit','0',true),set_config('work_mem','4MB',true)`)
		l.must(e)
		var work CatalogSearchWork
		start := time.Now()
		keys, e := searchCatalogConjunction(ctx, tx, ns, "a", []string{"title", "loan", "state"}, []string{"title", "loanState"}, &work)
		l.must(e)
		if len(keys) != len(ladder)+1 {
			l.t.Fatal("lost conjunction matches", len(keys))
		}
		var raw []byte
		l.must(tx.QueryRowContext(ctx, "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) "+catalogConjunctionSQL, ns, catalogHash("a"), both).Scan(&raw))
		l.must(tx.Rollback())
		if !strings.Contains(string(raw), "file_catalog_conjunction_gin") {
			l.t.Fatal("native index not used", string(raw))
		}
		var explain any
		l.must(json.Unmarshal(raw, &explain))
		var indexBytes int64
		l.must(p.DB.QueryRowContext(ctx, `SELECT pg_relation_size('qualification.file_catalog_conjunction_gin')`).Scan(&indexBytes))
		ladder = append(ladder, map[string]any{"synthetic_metadata_cards": n, "matching_cards": len(keys), "elapsed_ms": time.Since(start).Milliseconds(), "work": work, "explain": explain, "shared_index_bytes": indexBytes})
		report["metadata_only_ladder"] = ladder
	}
}
