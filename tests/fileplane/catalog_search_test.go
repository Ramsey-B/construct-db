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

	"jsonstorage/internal/jsonprofile"
)

func TestCatalogSearchTokensAndBounds(t *testing.T) {
	got := catalogSearchTokens("displayName ownerID HTTPServer résumé")
	want := []string{"display", "displayname", "http", "httpserver", "id", "name", "owner", "ownerid", "résumé", "server"}
	if !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
	s := jsonprofile.Summary{Version: jsonprofile.Version, Complete: true, Fields: []jsonprofile.Field{{Path: `$["software"][]["displayName"]`}, {Path: `$["\u006fwner\"ID"]`}}}
	terms, ok := catalogStructuralTerms(s)
	if !ok || !reflect.DeepEqual(terms, []string{"display", "displayname", "id", "name", "owner", "software"}) {
		t.Fatal(terms, ok)
	}
	for _, path := range []string{`$["unterminated]`, `bad`, `$["x"`, `$["x"]garbage`, `$["` + strings.Repeat("a", 65) + `"]`} {
		s.Fields = []jsonprofile.Field{{Path: path}}
		if _, ok := catalogStructuralTerms(s); ok {
			t.Fatalf("accepted %q", path)
		}
	}
	s.Fields = nil
	for i := 0; i < 64; i++ {
		s.Fields = append(s.Fields, jsonprofile.Field{Path: fmt.Sprintf(`$["a%d b%d c%d d%d e%d"]`, i, i, i, i, i)})
	}
	if _, ok := catalogStructuralTerms(s); ok {
		t.Fatal("silently truncated term budget")
	}
	p := &Plane{}
	for _, terms := range [][]string{nil, {""}, {"CamelCase"}, {"a", "a"}, {"x y"}, {strings.Repeat("a", 65)}, {"x", "y", "z", "a", "b", "c", "d", "e", "f"}, {"\xff"}} {
		if _, err := p.SearchCatalogCollections(context.Background(), "fp_1", CatalogSearchRequest{Tenant: "t", Terms: terms}); err == nil {
			t.Fatal("invalid request accepted", terms)
		}
	}
}

// Metadata-only scale fixture, not an ingestion or model qualification. Root
// publication/invalidation uses real methods; bulk distractors are synthetic SQL
// metadata to isolate index work without generating a large raw corpus.
func TestComposeCatalogSearch(t *testing.T) {
	if os.Getenv("FILEPLANE_CATALOG_SEARCH") != "1" {
		t.Skip("explicit local metadata qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(p.Bootstrap(ctx))
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	_, err = p.CreateCollectionDomain(ctx, ns, []string{"tenant", "other"}, 0)
	must(err)
	report := map[string]any{"namespace": ns, "profile": "structural-discovery-v1", "metadata_only": true, "scale_qualified": false, "model_calls": 0}
	defer func() { report["passed"] = !t.Failed(); t.Logf("DISCOVERY_EVIDENCE %s", mustJSON(report)) }()
	prepare := func(tenant, collection, body string) *catalogAttempt {
		t.Helper()
		scope := jsonprofile.Collection{TenantID: tenant, CollectionID: collection}
		tx, e := p.DB.BeginTx(ctx, nil)
		must(e)
		defer tx.Rollback()
		must(invalidateCatalog(ctx, tx, ns, []catalogTarget{{scope, ""}}))
		must(tx.Commit())
		prof, e := jsonprofile.New(jsonprofile.Source{Collection: scope, Slice: "metadata-only", Snapshot: "fixture"}, catalogLimits())
		must(e)
		if body != "" {
			must(prof.Observe([]byte(body)))
		}
		evidence, e := prof.Evidence("")
		must(e)
		a := &catalogAttempt{Namespace: ns, Key: catalogHash(tenant, collection), Scope: scope, Status: "ready", Evidence: evidence}
		must(p.DB.QueryRowContext(ctx, `SELECT n.generation,n.incarnation::text,r.version FROM qualification.file_catalog_nodes n JOIN qualification.file_routing_domains r USING(namespace) WHERE n.namespace=$1 AND n.collection_key=$2 AND n.prefix=''`, ns, a.Key).Scan(&a.Generation, &a.Incarnation, &a.RouteVersion))
		return a
	}
	search := func(tenant string, terms ...string) *CatalogSearchResult {
		t.Helper()
		out, e := p.SearchCatalogCollections(ctx, ns, CatalogSearchRequest{Tenant: tenant, Terms: terms})
		must(e)
		return out
	}
	expectError := func(want error, terms ...string) {
		t.Helper()
		out, e := p.SearchCatalogCollections(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: terms})
		if !errors.Is(e, want) || out != nil {
			t.Fatalf("wanted refusal %v; got %+v %v", want, out, e)
		}
	}
	device := prepare("tenant", "opaque-a", `{"id":"d1","software":[{"displayName":"Notepad++","version":"8"}]}`)
	expectError(ErrCatalogSearchIncomplete, "software")
	must(p.catalogFinish(ctx, device))
	pub, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"software"}})
	must(e)
	if !pub.LiveCoverageComplete || pub.PublishedView == "" {
		t.Fatal("missing published view", pub)
	}
	stableView := pub.PublishedView
	for i := 0; i < 20; i++ {
		device = prepare("tenant", "opaque-a", fmt.Sprintf(`{"id":"d%d","software":[{"displayName":"Changed","version":"9"}]}`, i))
		pub, e = p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"software"}, PublishedView: stableView})
		must(e)
		if pub.LiveCoverageComplete || len(pub.Candidates) != 1 {
			t.Fatal("pending evidence hidden or published discovery unavailable", pub)
		}
		fields, e := p.ReadPublishedFields(ctx, ns, "tenant", stableView, []string{"opaque-a"})
		must(e)
		if fields.LiveCoverageComplete || len(fields.Fields["opaque-a"]) == 0 {
			t.Fatal("published fields unavailable during writes")
		}
		expectError(ErrCatalogSearchIncomplete, "software")
		must(p.catalogFinish(ctx, device))
		pub, e = p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"software"}, PublishedView: stableView})
		must(e)
		if !pub.LiveCoverageComplete {
			t.Fatal("value-only publication did not restore live coverage")
		}
	}
	var retained int
	must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_published WHERE namespace=$1`, ns).Scan(&retained))
	if retained != 1 {
		t.Fatal("published metadata history grew with raw revisions", retained)
	}
	// A fresh client resumes the published version; no in-memory session/lease.
	reopened, e := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	must(e)
	_, e = reopened.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"software"}, PublishedView: stableView})
	must(e)
	must(reopened.DB.Close())
	device = prepare("tenant", "opaque-a", `{"id":"d1","software":[{"displayName":"Name","version":9}]}`)
	must(p.catalogFinish(ctx, device))
	if _, e = p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"software"}, PublishedView: stableView}); !errors.Is(e, ErrCatalogView) {
		t.Fatal("type drift did not fence old publication", e)
	}
	if _, e = p.ReadPublishedFields(ctx, ns, "tenant", stableView, []string{"opaque-a"}); !errors.Is(e, ErrCatalogView) {
		t.Fatal("old field continuation accepted", e)
	}
	if _, e = p.groundDiscoveryHints(ctx, ns, "tenant", stableView, []string{"softwareVersion"}); !errors.Is(e, ErrCatalogView) {
		t.Fatal("old grounded vocabulary accepted", e)
	}
	device = prepare("tenant", "opaque-a", `{"id":"d1","software":[{"displayName":"Name","version":"9"}]}`)
	must(p.catalogFinish(ctx, device))
	report["published_discovery_during_pending_writes"] = 20
	report["value_only_revisions_retained_cards"] = retained
	var before, after string
	must(p.DB.QueryRowContext(ctx, `SELECT string_agg(term||':'||xmin::text,',' ORDER BY term) FROM qualification.file_catalog_terms WHERE namespace||':'||collection_key=$1||':'||$2 AND namespace=$1 AND collection_key=$2`, ns, device.Key).Scan(&before))
	device = prepare("tenant", "opaque-a", `{"id":"d2","software":[{"displayName":"Changed","version":"9"}]}`)
	must(p.catalogFinish(ctx, device))
	must(p.DB.QueryRowContext(ctx, `SELECT string_agg(term||':'||xmin::text,',' ORDER BY term) FROM qualification.file_catalog_terms WHERE namespace||':'||collection_key=$1||':'||$2 AND namespace=$1 AND collection_key=$2`, ns, device.Key).Scan(&after))
	if before != after {
		t.Fatal("unchanged schema rewrote posting tuples")
	}
	foreign := prepare("other", "opaque-a", `{"software":[],"privateTenantMarker":true}`)
	// Other tenant's pending evidence must not block this one.
	if out := search("tenant", "software"); len(out.Candidates) != 1 || !out.LexicalComplete {
		t.Fatal(out)
	}
	must(p.catalogFinish(ctx, foreign))
	groundView, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"software"}})
	must(e)
	grounded, e := p.groundDiscoveryHints(ctx, ns, "tenant", groundView.PublishedView, []string{"privateTenantMarker", "notepad", "opaque", "softwareVersion"})
	must(e)
	if !reflect.DeepEqual(grounded.Terms, []string{"software", "version"}) {
		t.Fatal("grounding exposed another tenant, raw values or opaque IDs", grounded)
	}
	if _, e := p.groundDiscoveryHints(ctx, ns, "other", groundView.PublishedView, []string{"software"}); !errors.Is(e, ErrCatalogView) {
		t.Fatal("cross-tenant view accepted", e)
	}
	if out := search("tenant", "privatetenantmarker"); len(out.Candidates) != 0 {
		t.Fatal("tenant leakage", out)
	}
	if out := search("tenant", "notepad"); len(out.Candidates) != 0 {
		t.Fatal("raw values were indexed", out)
	}
	if out := search("tenant", "opaque"); len(out.Candidates) != 0 {
		t.Fatal("opaque collection IDs were parsed", out)
	}
	// Another meaning with the same fields is not arbitrarily picked as winner.
	other := prepare("tenant", "opaque-b", `{"software":{"version":"contract","displayName":"licence"}}`)
	must(p.catalogFinish(ctx, other))
	if out := search("tenant", "software", "version"); len(out.Candidates) != 2 || !out.NeedsSelection {
		t.Fatal("ambiguity hidden", out)
	}
	removed := prepare("tenant", "opaque-b", "")
	expectError(ErrCatalogSearchIncomplete, "software")
	must(p.catalogFinish(ctx, removed))
	if out := search("tenant", "software"); len(out.Candidates) != 1 {
		t.Fatal("deleted fields survived", out)
	}
	// Old work cannot resurrect removed terms after a newer generation.
	if err = p.catalogFinish(ctx, other); !errors.Is(err, ErrCatalogStale) {
		t.Fatal("stale publication", err)
	}
	// Existing ready roots are indexed by the same automatic worker step.
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state='pending' WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, device.Key)
	must(err)
	expectError(ErrCatalogSearchIncomplete, "software")
	worked, e := p.catalogStep(ctx, ns, nil)
	must(e)
	if !worked {
		t.Fatal("backfill not scheduled")
	}
	if out := search("tenant", "software"); len(out.Candidates) != 1 {
		t.Fatal(out)
	}
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state='pending' WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, device.Key)
	must(err)
	var replacement *catalogAttempt
	worked, e = p.catalogSearchBackfill(ctx, ns, func() {
		replacement = prepare("tenant", "opaque-a", `{"id":"d3","software":[{"displayName":"Changed again","version":"10"}]}`)
	})
	must(e)
	if !worked {
		t.Fatal("backfill race did not execute")
	}
	expectError(ErrCatalogSearchIncomplete, "software")
	must(p.catalogFinish(ctx, replacement))
	device = replacement
	// Rollback cannot expose half-replaced postings or clear coverage gaps.
	tx, e := p.DB.BeginTx(ctx, nil)
	must(e)
	must(replaceCatalogTerms(ctx, tx, ns, device.Key, "tenant", "ready", []string{"wrong"}))
	must(tx.Rollback())
	if out := search("tenant", "software"); len(out.Candidates) != 1 {
		t.Fatal("rollback lost terms")
	}
	_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_catalog_splits(namespace,tenant_key,tenant,prefix) VALUES($1,$2,'tenant','')`, ns, catalogHash("tenant"))
	must(err)
	expectError(ErrCatalogSearchIncomplete, "software")
	_, err = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2`, ns, catalogHash("tenant"))
	must(err)
	// Incremental growth: a ubiquitous id term is never counted or scanned in
	// full. The rare software anchor must still recover a target past its prefix.
	var ladder []map[string]any
	previous := 0
	for _, count := range []int{0, 1000, 10000, 100000} {
		if count > previous {
			tx, e := p.DB.BeginTx(ctx, nil)
			must(e)
			_, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_collections SELECT $1,lpad(to_hex(i),64,'0'),$2,'tenant','noise-'||i FROM generate_series($3::int,$4::int) g(i)`, ns, catalogHash("tenant"), previous+1, count)
			must(e)
			_, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_nodes(namespace,collection_key,tenant_key,prefix,status,search_state) SELECT $1,lpad(to_hex(i),64,'0'),$2,'','ready','ready' FROM generate_series($3::int,$4::int) g(i)`, ns, catalogHash("tenant"), previous+1, count)
			must(e)
			_, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_terms SELECT $1,$2,t,lpad(to_hex(i),64,'0') FROM generate_series($3::int,$4::int) g(i) CROSS JOIN unnest(ARRAY['id','state']) s(t)`, ns, catalogHash("tenant"), previous+1, count)
			must(e)
			must(tx.Commit())
			previous = count
		}
		started := time.Now()
		out := search("tenant", "id", "software")
		published, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "tenant", Terms: []string{"id", "software"}})
		must(e)
		if len(published.Candidates) != 1 || published.Work.PostingRows > 66 || published.Work.CardsRead != 1 {
			t.Fatal("published retrieval lost bounded work", published)
		}
		if len(out.Candidates) != 1 || out.Candidates[0].Collection != "opaque-a" || !out.LexicalComplete || out.NeedsSelection {
			t.Fatal(out)
		}
		if out.Work.PostingRows > 66 || out.Work.MembershipChecks > 1 || out.Work.CardsRead != 1 {
			t.Fatal("work grew with catalog", out.Work)
		}
		grounded, e := p.groundDiscoveryHints(ctx, ns, "tenant", published.PublishedView, []string{"id", "software", "absent"})
		must(e)
		if !reflect.DeepEqual(grounded.Terms, []string{"id", "software"}) || grounded.Checks != 3 || grounded.PostingRows != 2 {
			t.Fatal("grounding work grew with catalog", grounded)
		}
		if count >= 1000 {
			expectError(ErrCatalogSearchBroad, "id")
			expectError(ErrCatalogSearchBroad, "id", "state")
			if _, e := p.discoverHints(ctx, ns, "tenant", published.PublishedView, []string{"softwareVersion", "id"}); !errors.Is(e, ErrCatalogSearchBroad) {
				t.Fatal("selective hint hid common-only overflow", e)
			}
		}
		encoded, e := json.Marshal(out)
		must(e)
		ladder = append(ladder, map[string]any{"additional_collections": count, "work": out.Work, "published_work": published.Work, "grounding_work": grounded, "response_bytes": len(encoded), "elapsed_ms": time.Since(started).Milliseconds()})
	}
	report["ladder"] = ladder
	// Inspect the actual PostgreSQL plan, not just the application LIMIT.
	_, err = p.DB.ExecContext(ctx, `ANALYZE qualification.file_catalog_terms; ANALYZE qualification.file_catalog_nodes; ANALYZE qualification.file_catalog_collections`)
	must(err)
	plans := map[string]any{}
	report["plans"] = plans
	for _, probe := range []struct {
		name, query string
		args        []any
	}{
		{"common_term", catalogTermProbeSQL, []any{ns, catalogHash("tenant"), "id"}},
		{"rare_term", catalogTermProbeSQL, []any{ns, catalogHash("tenant"), "software"}},
		{"exact_membership", catalogTermMembershipSQL, []any{ns, catalogHash("tenant"), "id", []string{device.Key}}},
		{"grounding", discoveryGroundingSQL, []any{ns, catalogHash("tenant"), []string{"id", "software", "absent"}}},
		{"coverage_gap", catalogSearchGapsSQL, []any{ns, catalogHash("tenant")}},
		{"selected_cards", catalogSearchCardsSQL, []any{ns, []string{device.Key}}},
	} {
		var explain []byte
		must(p.DB.QueryRowContext(ctx, `EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) `+probe.query, probe.args...).Scan(&explain))
		var plan []any
		must(json.Unmarshal(explain, &plan))
		plans[probe.name] = plan
		var inspect func(any)
		inspect = func(v any) {
			switch x := v.(type) {
			case map[string]any:
				if x["Node Type"] == "Seq Scan" && (x["Relation Name"] == "file_catalog_terms" || x["Relation Name"] == "file_catalog_nodes" || x["Relation Name"] == "file_catalog_collections") {
					t.Fatal("unbounded metadata scan", probe.name, string(explain))
				}
				if x["Relation Name"] == "file_catalog_terms" {
					cond, _ := x["Index Cond"].(string)
					if !strings.Contains(cond, "namespace =") || !strings.Contains(cond, "tenant_key =") || !strings.Contains(cond, "term =") {
						t.Fatal("posting lookup filters rather than seeks its exact scope", probe.name, string(explain))
					}
					if removed, ok := x["Rows Removed by Filter"].(float64); ok && removed != 0 {
						t.Fatal("posting scan filters unrelated entries", probe.name, string(explain))
					}
				}
				for _, child := range x {
					inspect(child)
				}
			case []any:
				for _, child := range x {
					inspect(child)
				}
			}
		}
		inspect(plan)
	}
	// Evidence overflow is explicit and does not poison ordinary root status.
	wide := prepare("tenant", "wide", `{"`+strings.Repeat("z", 65)+`":true}`)
	must(p.catalogFinish(ctx, wide))
	expectError(ErrCatalogSearchIncomplete, "software")
	var status, state string
	must(p.DB.QueryRowContext(ctx, `SELECT status,search_state FROM qualification.file_catalog_nodes WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, wide.Key).Scan(&status, &state))
	if status != "ready" || state != "refused" {
		t.Fatal(status, state)
	}
	wide = prepare("tenant", "wide", "")
	must(p.catalogFinish(ctx, wide))
	if out := search("tenant", "software"); len(out.Candidates) != 1 {
		t.Fatal(out)
	}
}
