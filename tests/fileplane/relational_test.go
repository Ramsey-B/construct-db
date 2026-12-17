package fileplane

import (
	"context"
	"crypto/sha256"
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

func TestRelationalCompiler(t *testing.T) {
	left := jsonprofile.Collection{TenantID: "a", CollectionID: "left"}
	right := jsonprofile.Collection{TenantID: "a", CollectionID: "right"}
	c := RelationalContext{Relation: CollectionRelation{ID: "declared", Left: "left", Right: "right"}, Fields: map[string][]jsonprofile.Field{}}
	for _, scope := range []jsonprofile.Collection{left, right} {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: scope, Slice: "fixture", Snapshot: "fixture"}, catalogLimits())
		if err := p.Observe([]byte(`{"id":"x","items":[{"name":"n","version":"v"}],"other":[{"value":"v"}],"a.b[odd]'":"literal"}`)); err != nil {
			t.Fatal(err)
		}
		c.Fields[scope.CollectionID] = p.Summary().Fields
	}
	id := func(col, path string) string {
		for _, f := range c.Fields[col] {
			if f.Path == path {
				return f.ID
			}
		}
		t.Fatal(path)
		return ""
	}
	c.Relation.LeftField = id("left", `$["id"]`)
	c.Relation.RightField = id("right", `$["id"]`)
	proposal := CollectionQueryProposal{"ready", "declared", "right_count", []CollectionPredicate{{id("left", `$["items"][]["name"]`), "a' OR true --"}, {id("left", `$["items"][]["version"]`), "2"}}}
	text, _, err := relationalSQL("fp_1", "a", 1, []string{"slice"}, c, proposal)
	if err != nil || strings.Count(text, "any_match(") != 1 || !strings.Contains(text, "a'' OR true --") || !strings.Contains(text, "EXISTS") {
		t.Fatal(text, err)
	}
	path := `$["a.b[odd]'"]`
	if got, e := relationPath(path); e != nil || got != path {
		t.Fatal(got, e)
	}
	for _, path := range []string{"$.x", "$[]", "$[0]", `$["x"] OR true`} {
		if _, e := relationPath(path); e == nil {
			t.Fatal("accepted path", path)
		}
	}
	for _, b := range []string{`{"status":"ready","status":"abstained"}`, `{"sql":"SELECT 1"}`, `{} {}`} {
		if _, e := DecodeCollectionQuery([]byte(b)); e == nil {
			t.Fatal("accepted proposal", b)
		}
	}
	bad := proposal
	bad.Predicates = append(append([]CollectionPredicate{}, proposal.Predicates...), CollectionPredicate{id("left", `$["other"][]["value"]`), "v"})
	if _, _, e := relationalSQL("fp_1", "a", 1, []string{"slice"}, c, bad); e == nil {
		t.Fatal("cross-array predicates accepted")
	}
	bad = proposal
	bad.Predicates = []CollectionPredicate{{id("right", `$["id"]`), "x"}}
	if _, _, e := relationalSQL("fp_1", "a", 1, []string{"slice"}, c, bad); e == nil {
		t.Fatal("foreign predicate accepted")
	}
	bad = proposal
	bad.Result = "delete"
	if _, _, e := relationalSQL("fp_1", "a", 1, []string{"slice"}, c, bad); e == nil {
		t.Fatal("unallowed result")
	}
	for _, slices := range [][]string{nil, make([]string, 17)} {
		if _, _, e := relationalSQL("fp_1", "a", 1, slices, c, proposal); e == nil {
			t.Fatal("slice budget accepted")
		}
	}
	bad = proposal
	bad.Predicates = append(append([]CollectionPredicate{}, proposal.Predicates...), proposal.Predicates[0])
	if _, _, e := relationalSQL("fp_1", "a", 1, []string{"slice"}, c, bad); e == nil {
		t.Fatal("duplicate predicate accepted")
	}
}

type relationalCase struct {
	Name, Question string
	Context        RelationalContext
	Proposal       CollectionQueryProposal
	IDs            []string
	Count          *int64
	Abstain        bool
}

func TestComposeRelational(t *testing.T) {
	if os.Getenv("FILEPLANE_RELATIONAL") != "1" {
		t.Skip("explicit relational qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	projected := os.Getenv("FILEPLANE_PROJECTED") == "1"
	report := map[string]any{"profile": "generic-collection-relational-v1", "scale_qualified": false, "model_calls": 0, "typed_projections": false, "scan_budget_bytes": 8 << 20, "source_slice_limit": 16, "record_result_limit": 64}
	if projected {
		delete(report, "source_slice_limit")
		report["selected_collection_slice_limit"] = 16
		report["directory_key_probe_limit"] = directoryProbeLimit
		report["profile"] = "selected-string-projection-v1"
		report["typed_projections"] = true
	}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	// Use the actual engine to test path encoding, including keys whose JSON
	// representation contains escapes unsupported by Trino's path tokenizer.
	for _, key := range []string{"a.b[odd]'", "quote\"slash\\", "<α>&\u2028", "line\nbreak"} {
		encoded, _ := json.Marshal(key)
		path, e := relationPath("$[" + string(encoded) + "]")
		l.must(e)
		body, _ := json.Marshal(map[string]string{key: "exact"})
		got, e := q.Query(ctx, "SELECT json_extract_scalar("+sqlString(string(body))+","+sqlString(path)+")")
		l.must(e)
		if len(got.Rows) != 1 || len(got.Rows[0]) != 1 || string(got.Rows[0][0]) != `"exact"` {
			t.Fatal("literal field path", key, got.Rows)
		}
	}
	if _, e := relationPath(`$["\u0000"]`); !errors.Is(e, ErrRelational) {
		t.Fatal("NUL key path not refused")
	}
	l.check("quoted_unicode_control_and_punctuation_field_names_preserve_literal_identity")
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	if projected {
		var definitions []StringProjection
		for _, tenant := range []string{"a", "b"} {
			definitions = append(definitions,
				StringProjection{jsonprofile.Collection{TenantID: tenant, CollectionID: "devices"}, []string{`$["owner"]`, `$["software"][]["name"]`, `$["software"][]["version"]`}, `$["software"]`},
				StringProjection{jsonprofile.Collection{TenantID: tenant, CollectionID: "users"}, []string{`$["id"]`}, ""},
				StringProjection{jsonprofile.Collection{TenantID: tenant, CollectionID: "orders"}, []string{`$["customer"]`, `$["lines"][]["sku"]`, `$["lines"][]["batch"]`}, `$["lines"]`},
				StringProjection{jsonprofile.Collection{TenantID: tenant, CollectionID: "customers"}, []string{`$["id"]`}, ""})
		}
		_, err = p.CreateProjectedCollectionDomain(ctx, ns, []string{"a", "b"}, 0, definitions)
	} else {
		_, err = p.CreateCollectionDomain(ctx, ns, []string{"a", "b"}, 0)
	}
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	var scopes []jsonprofile.Collection
	for _, tenant := range []string{"a", "b"} {
		for _, col := range []string{"devices", "users", "orders", "customers"} {
			scopes = append(scopes, jsonprofile.Collection{TenantID: tenant, CollectionID: col})
		}
	}
	l.must(p.RegisterCollections(ctx, ns, scopes))
	body := map[string]string{}
	m := func(col, id string, rev int64, b string) CollectionMutation {
		return CollectionMutation{Tenant: "a", Collection: col, ID: id, Revision: rev, Body: b, Delete: b == ""}
	}
	seed := []CollectionMutation{
		m("devices", "d1", 1, " {\"owner\":\"u1\",\"software\":[{\"name\":\"Notepad++\",\"version\":\"8.6\"}]}\n"),
		m("devices", "d2", 1, `{"owner":"u2","software":[{"name":"Notepad++","version":"8.5"},{"name":"Other","version":"8.6"}]}`),
		m("devices", "d3", 1, `{"owner":"u1","software":[{"name":"Notepad++","version":"8.6"},{"name":"Notepad++","version":"8.6"}]}`),
		m("devices", "orphan", 1, `{"owner":"missing","software":[{"name":"Notepad++","version":"8.6"}]}`),
		m("devices", "null", 1, `{"owner":null,"software":[]}`),
		m("users", "u1", 1, `{"id":"u1","name":"Ramsey"}`), m("users", "u2", 1, `{"id":"u2","name":"Other"}`),
		m("orders", "o1", 1, `{"customer":"c1","lines":[{"sku":"Bolt","batch":"red"}]}`),
		m("orders", "o2", 1, `{"customer":"c2","lines":[{"sku":"Bolt","batch":"blue"},{"sku":"Nut","batch":"red"}]}`),
		m("orders", "o3", 1, `{"customer":"c1","lines":[{"sku":"Bolt","batch":"red"},{"sku":"Bolt","batch":"red"}]}`),
		m("customers", "c1", 1, `{"id":"c1","company":"Acme"}`), m("customers", "c2", 1, `{"id":"c2","company":"Other"}`),
		{Tenant: "b", Collection: "devices", ID: "secret", Revision: 1, Body: `{"owner":"u1","software":[{"name":"Notepad++","version":"8.6"}]}`},
		{Tenant: "b", Collection: "users", ID: "u1", Revision: 1, Body: `{"id":"u1","secret":true}`},
	}
	if projected {
		// Widen an unrelated field with deterministic, less-compressible hex.
		// Repeated text compresses so well that the extra projection files can
		// cost more; keep the engine's processed-byte metric, not an S3 claim.
		var padding strings.Builder
		for i := 0; i < 1536; i++ {
			fmt.Fprintf(&padding, "%x", sha256.Sum256([]byte(fmt.Sprint(i))))
		}
		seed[0].Body = strings.TrimSuffix(seed[0].Body, "}\n") + `,"unselected_payload":"` + padding.String() + `"}` + "\n"
	}
	for _, v := range seed {
		if v.Tenant == "a" {
			body[v.Collection+"/"+v.ID] = v.Body
		}
	}
	write := func(op string, ms ...CollectionMutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}, 1)
		l.must(e)
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
	}
	write("seed", seed...)
	settle := func() {
		worker, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- p.RunCollectionProfiler(worker, q, ns, 25*time.Millisecond, nil) }()
		defer func() { stop(); <-done }()
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			var n int
			l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending')+(SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending')+(SELECT count(*) FROM qualification.file_catalog_splits WHERE namespace=$1)`, ns).Scan(&n))
			if n == 0 {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("relational catalog freshness deadline")
	}
	settle()
	field := func(col, path string) string {
		page, e := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "a", Collections: []string{col}, Limit: 16})
		l.must(e)
		for _, f := range page.Fields {
			if f.Field.Path == path {
				return f.Field.ID
			}
		}
		t.Fatal("missing field", col, path)
		return ""
	}
	it := CollectionRelation{ID: "device-owner", Left: "devices", Right: "users", LeftField: field("devices", `$["owner"]`), RightField: field("users", `$["id"]`), Description: "A device owner references the user id; exact string equality. Unmatched owners are allowed."}
	commerce := CollectionRelation{ID: "order-customer", Left: "orders", Right: "customers", LeftField: field("orders", `$["customer"]`), RightField: field("customers", `$["id"]`), Description: "An order customer references the customer id; exact string equality."}
	cit, e := p.ReadRelationalContext(ctx, ns, "a", it)
	l.must(e)
	cc, e := p.ReadRelationalContext(ctx, ns, "a", commerce)
	l.must(e)
	ips := []CollectionPredicate{{field("devices", `$["software"][]["name"]`), "Notepad++"}, {field("devices", `$["software"][]["version"]`), "8.6"}}
	cps := []CollectionPredicate{{field("orders", `$["lines"][]["sku"]`), "Bolt"}, {field("orders", `$["lines"][]["batch"]`), "red"}}
	three, two, one := int64(3), int64(2), int64(1)
	cases := []relationalCase{
		{"it-count", "How many device records have Notepad++ version 8.6 installed? Include devices whose owner is missing.", cit, CollectionQueryProposal{"ready", it.ID, "left_count", ips}, nil, &three, false},
		{"it-records", "Return the original device records with Notepad++ version 8.6 installed.", cit, CollectionQueryProposal{"ready", it.ID, "left_records", ips}, []string{"d1", "d3", "orphan"}, nil, false},
		{"it-related", "Return user records connected as owners to devices with Notepad++ version 8.6 installed.", cit, CollectionQueryProposal{"ready", it.ID, "right_records", ips}, []string{"u1"}, nil, false},
		{"it-related-count", "How many user records are owners of devices with Notepad++ version 8.6 installed? Count users, not devices or software entries.", cit, CollectionQueryProposal{"ready", it.ID, "right_count", ips}, nil, &one, false},
		{"commerce-count", "How many order records contain a line with sku Bolt and batch red on that same line?", cc, CollectionQueryProposal{"ready", commerce.ID, "left_count", cps}, nil, &two, false},
		{"commerce-related", "Return customer records for orders containing a line with sku Bolt and batch red on that same line.", cc, CollectionQueryProposal{"ready", commerce.ID, "right_records", cps}, []string{"c1"}, nil, false},
	}
	run := func(name string, c RelationalContext, proposal CollectionQueryProposal) (CollectionQueryResult, *PreparedCollectionQuery) {
		a, e := p.PrepareCollectionQuery(ctx, ns, "a", name, c.View, c.Relation, proposal)
		l.must(e)
		if a.Projected != projected || (projected && (strings.Contains(a.sql, "json_extract") || (strings.HasSuffix(proposal.Result, "_count") && strings.Contains(a.sql, ".raw ")))) {
			t.Fatal("wrong projection execution path", a.sql)
		}
		out, e := p.ExecuteCollectionQuery(ctx, q, a)
		l.must(e)
		if projected && (out.CoverageStats != nil || out.CoverageMethod != "publication-proof") {
			t.Fatal("coverage data scan on enrolled domain", out)
		}
		l.must(p.ReleasePin(ctx, ns, name))
		return out, a
	}
	check := func(tc relationalCase, out CollectionQueryResult) {
		if !out.Complete {
			t.Fatal("incomplete result", tc.Name)
		}
		if tc.Count != nil {
			if out.Count == nil || *out.Count != *tc.Count {
				t.Fatal("count oracle", tc.Name, out)
			}
		} else {
			var ids []string
			for _, rec := range out.Records {
				ids = append(ids, rec.ID)
				if body[out.Collection+"/"+rec.ID] != rec.Body {
					t.Fatal("raw bytes changed", tc.Name)
				}
			}
			if !reflect.DeepEqual(ids, tc.IDs) {
				t.Fatal("record oracle", tc.Name, ids, tc.IDs)
			}
		}
	}
	var observations []map[string]any
	for i, tc := range cases {
		out, a := run(fmt.Sprintf("case-%d", i), tc.Context, tc.Proposal)
		check(tc, out)
		observations = append(observations, map[string]any{"case": tc.Name, "input_files": a.InputFiles, "input_bytes": a.InputBytes, "pruning": a.Pruning, "stats": out.Stats, "coverage_stats": out.CoverageStats, "coverage_method": out.CoverageMethod, "hydration_stats": out.HydrationStats, "hydration_files": out.HydrationFiles, "hydration_bytes": out.HydrationBytes})
		if projected && i == 0 {
			pair, e := p.PinRoutedCurrent(ctx, ns, "raw-comparison")
			l.must(e)
			sql, _, e := relationalSQL(ns, "a", pair.RawSnapshot, []string{routeSlice("a", "")}, tc.Context, tc.Proposal)
			l.must(e)
			raw, e := q.Query(ctx, sql)
			l.must(e)
			if len(raw.Rows) != 1 || string(raw.Rows[0][0]) != "3" || out.CoverageMethod != "publication-proof" || out.CoverageStats != nil {
				t.Fatal("wide-payload comparison", raw.Rows)
			}
			projectedBytes := out.Stats.ProcessedBytes
			report["wide_payload_count_comparison"] = map[string]any{"unselected_payload_bytes": 96 << 10, "raw_stats": raw.Stats, "projected_stats": out.Stats, "coverage_stats": out.CoverageStats, "projected_total_processed_bytes": projectedBytes, "scale_qualified": false}
			if projectedBytes >= raw.Stats.ProcessedBytes {
				t.Fatal("projection did not reduce engine-reported input", projectedBytes, raw.Stats.ProcessedBytes)
			}
			l.must(p.ReleasePin(ctx, ns, "raw-comparison"))
		}
	}
	report["deterministic_cases"] = observations
	l.check("same_generic_compiler_executes_exact_it_and_commerce_array_filters_counts_and_related_raw_records")
	l.check("same_element_semantics_orphans_duplicates_and_cross_tenant_collisions_match_independent_oracles")
	qualifyDiscoveredQueries(l, ns, report, cases, check)
	if os.Getenv("FILEPLANE_RELATIONAL_MODEL") == "1" {
		qualifyRelationalModels(l, report, cases, run, check)
	}
	// Snapshot and catalog are captured together before either side changes.
	pinned, e := p.PrepareCollectionQuery(ctx, ns, "a", "historical", cit.View, it, cases[2].Proposal)
	l.must(e)
	write("replace-both", m("devices", "d1", 2, `{"owner":"u2","software":[{"name":"Notepad++","version":"9"}]}`), m("devices", "d3", 2, ""), m("users", "u1", 2, `{"id":"u1","name":"Changed"}`))
	if _, e = p.PrepareCollectionQuery(ctx, ns, "a", "stale", cit.View, it, cases[2].Proposal); e == nil {
		t.Fatal("pending catalog admitted stale plan")
	}
	out, e := p.ExecuteCollectionQuery(ctx, q, pinned)
	l.must(e)
	check(cases[2], out)
	l.must(p.ReleasePin(ctx, ns, "historical"))
	settle()
	fresh, e := p.ReadRelationalContext(ctx, ns, "a", it)
	l.must(e)
	if _, e = p.PrepareCollectionQuery(ctx, ns, "a", "old-view", cit.View, it, cases[2].Proposal); !errors.Is(e, ErrRelational) {
		t.Fatal("old catalog view admitted", e)
	}
	out, _ = run("new-count", fresh, cases[0].Proposal)
	if out.Count == nil || *out.Count != 1 {
		t.Fatal("replacement/delete count", out)
	}
	out, _ = run("new-related", fresh, cases[2].Proposal)
	if len(out.Records) != 0 {
		t.Fatal("deleted relation still returned", out)
	}
	l.check("catalog_admission_fences_stale_plans_and_pinned_joins_survive_both_side_mutation")
	if projected {
		// Preserve all projection columns through bounded rebuild and online split.
		beforeSplit, e := p.PrepareCollectionQuery(ctx, ns, "a", "historical-split", fresh.View, it, cases[1].Proposal)
		l.must(e)
		beforeSplitOut, e := p.ExecuteCollectionQuery(ctx, q, beforeSplit)
		l.must(e)
		if !beforeSplitOut.Complete || len(beforeSplitOut.Records) != 1 {
			t.Fatal("pre-split record oracle", beforeSplitOut)
		}
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		maintenance := SliceMaintenancePlan{ns, "projected-rebuild", routeSlice("a", ""), base}
		l.must(p.StageSliceRebuild(ctx, q, maintenance, 1))
		l.must(p.AdoptSliceRebuild(ctx, maintenance, 1))
		_, e = p.CloseLifecycleOperation(ctx, ns, "projected-rebuild", 1)
		l.must(e)
		base, e = soakBases(ctx, p, ns)
		l.must(e)
		split := SplitPlan{Namespace: ns, Operation: "projected-split", Tenant: "a", Prefix: "", Version: 1, Base: base}
		l.must(p.StageSplit(ctx, q, split, 1))
		l.must(p.AdoptSplit(ctx, split, 1))
		_, e = p.CloseLifecycleOperation(ctx, ns, "projected-split", 1)
		l.must(e)
		afterSplitOut, e := p.ExecuteCollectionQuery(ctx, q, beforeSplit)
		l.must(e)
		if !afterSplitOut.Complete || !reflect.DeepEqual(beforeSplitOut.Records, afterSplitOut.Records) {
			t.Fatal("historical hydration changed across routing split", afterSplitOut)
		}
		l.must(p.ReleasePin(ctx, ns, "historical-split"))
		l.check("selected_raw_hydration_uses_pinned_routes_after_rebuild_and_split")
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		out, _ = run("after-split", fresh, cases[0].Proposal)
		if out.Count == nil || *out.Count != 1 {
			t.Fatal("projection split oracle", out)
		}
		l.check("selected_columns_survive_partition_rebuild_and_online_split")
		// 65 identical elements exceed projection fanout but not profiler limits.
		// The write still succeeds; even a predicate that excludes that record
		// cannot hide incomplete coverage and return a falsely exact aggregate.
		software := strings.TrimSuffix(strings.Repeat(`{"name":"Else","version":"1"},`, 65), ",")
		write("projection-overflow", m("devices", "overflow", 1, `{"owner":"u2","software":[`+software+`]}`))
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		a, e := p.PrepareCollectionQuery(ctx, ns, "a", "overflow", fresh.View, it, cases[0].Proposal)
		l.must(e)
		if _, e = p.ExecuteCollectionQuery(ctx, q, a); !errors.Is(e, ErrRelational) {
			t.Fatal("incomplete projection answered", e)
		}
		l.must(p.ReleasePin(ctx, ns, "overflow"))
		write("remove-overflow", m("devices", "overflow", 2, ""))
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		out, _ = run("coverage-restored", fresh, cases[0].Proposal)
		if out.Count == nil || *out.Count != 1 {
			t.Fatal("coverage restoration", out)
		}
		l.check("fanout_refusal_preserves_raw_write_and_blocks_false_exact_answers_until_deleted")
		// Cross the old all-tenant route ceiling with a second online split.
		// The directory admits only the two collections' exact member leaves.
		old, e := p.PrepareCollectionQuery(ctx, ns, "a", "directory-old", fresh.View, it, cases[0].Proposal)
		l.must(e)
		base, e = soakBases(ctx, p, ns)
		l.must(e)
		prefix := collectionRouteHash("devices", "orphan")[:1]
		nested := SplitPlan{Namespace: ns, Operation: "directory-nested-split", Tenant: "a", Prefix: prefix, Version: 2, Base: base}
		l.must(p.StageSplit(ctx, q, nested, 1))
		l.must(p.AdoptSplit(ctx, nested, 1))
		_, e = p.CloseLifecycleOperation(ctx, ns, nested.Operation, 1)
		l.must(e)
		out, e = p.ExecuteCollectionQuery(ctx, q, old)
		l.must(e)
		if out.Count == nil || *out.Count != 1 {
			t.Fatal("directory old split pin")
		}
		l.must(p.ReleasePin(ctx, ns, "directory-old"))
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		out, admitted := run("directory-31", fresh, cases[0].Proposal)
		var routeCount int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_routes WHERE namespace=$1 AND tenant='a' AND retired IS NULL`, ns).Scan(&routeCount))
		if routeCount != 31 || admitted.Directory == nil || len(admitted.Directory.Slices) > 16 || out.Count == nil || *out.Count != 1 {
			t.Fatal("31-route directory oracle", routeCount, admitted.Directory, out)
		}
		report["collection_directory"] = map[string]any{"tenant_routes": routeCount, "evidence": admitted.Directory, "pruning": admitted.Pruning, "populated_scale_qualified": false}
		l.check("31_tenant_routes_admit_bounded_collection_membership_without_all_route_enumeration")
		// Populate EVERY route with an unrelated collection, not only empty route
		// metadata. Its pending profiles must not block these unchanged roots.
		l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "a", CollectionID: "background"}}))
		rows, e := p.DB.QueryContext(ctx, `SELECT prefix FROM qualification.file_routes WHERE namespace=$1 AND tenant='a' AND retired IS NULL ORDER BY prefix`, ns)
		l.must(e)
		var noise []CollectionMutation
		for rows.Next() {
			var routePrefix string
			l.must(rows.Scan(&routePrefix))
			noise = append(noise, m("background", growthRecordID("background", routePrefix, len(noise)), 1, `{"unrelated":"present"}`))
		}
		l.must(rows.Err())
		rows.Close()
		if len(noise) != 31 {
			t.Fatal("unrelated populated-route fixture")
		}
		write("directory-unrelated-all-routes", noise...)
		out, withNoise := run("directory-with-noise", fresh, cases[0].Proposal)
		if out.Count == nil || *out.Count != 1 || withNoise.Directory.Probes != admitted.Directory.Probes || !reflect.DeepEqual(withNoise.Directory.Slices, admitted.Directory.Slices) {
			t.Fatal("unrelated collection grew directory work")
		}
		report["populated_collection_directory"] = map[string]any{"populated_routes": len(noise), "unrelated_records_written": len(noise), "evidence": withNoise.Directory, "pruning": withNoise.Pruning}
		l.check("populated_unrelated_collection_in_all_31_routes_does_not_expand_directory_or_block_ready_scope")
		old, e = p.PrepareCollectionQuery(ctx, ns, "a", "directory-before-match", fresh.View, it, cases[0].Proposal)
		l.must(e)
		selected := map[string]bool{}
		for _, s := range old.Directory.Slices {
			selected[s] = true
		}
		newID := ""
		for _, digit := range "0123456789abcdef" {
			if string(digit) != prefix && !selected[routeSlice("a", string(digit))] {
				newID = growthRecordID("devices", string(digit), 991)
				break
			}
		}
		if newID == "" {
			t.Fatal("missing excluded fixture leaf")
		}
		write("directory-new-match", m("devices", newID, 1, `{"owner":"u2","software":[{"name":"Notepad++","version":"8.6"}]}`))
		if _, e = p.PrepareCollectionQuery(ctx, ns, "a", "directory-pending", fresh.View, it, cases[0].Proposal); e == nil {
			t.Fatal("new member admitted stale directory")
		}
		out, e = p.ExecuteCollectionQuery(ctx, q, old)
		l.must(e)
		if out.Count == nil || *out.Count != 1 {
			t.Fatal("old directory changed with new member")
		}
		_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_reader_pins SET collection_directory=NULL WHERE namespace=$1 AND reader='directory-before-match'`, ns)
		l.must(e)
		if _, e = p.ExecuteCollectionQuery(ctx, nil, old); !errors.Is(e, ErrRelational) {
			t.Fatal("missing directory proof reached executor", e)
		}
		l.must(p.ReleasePin(ctx, ns, "directory-before-match"))
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		out, _ = run("directory-new-count", fresh, cases[0].Proposal)
		if out.Count == nil || *out.Count != 2 {
			t.Fatal("new directory omitted match")
		}
		out, _ = run("directory-new-join", fresh, cases[2].Proposal)
		if len(out.Records) != 1 || out.Records[0].ID != "u2" || out.Records[0].Body != body["users/u2"] {
			t.Fatal("cross-leaf raw join")
		}
		write("directory-remove-match", m("devices", newID, 2, ""))
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		out, _ = run("directory-deleted-count", fresh, cases[0].Proposal)
		if out.Count == nil || *out.Count != 1 {
			t.Fatal("deleted directory match remains")
		}
		l.check("new_directory_membership_delete_cross_leaf_join_historical_pins_and_missing_proof_remain_exact")
		// Populate all 31 routes with the queried collection itself. This is
		// stronger than unrelated-collection growth: membership-only admission
		// fails, but exact range pruning must retain the same answer and joins.
		rows, e = p.DB.QueryContext(ctx, `SELECT prefix FROM qualification.file_routes WHERE namespace=$1 AND tenant='a' AND retired IS NULL ORDER BY prefix`, ns)
		l.must(e)
		var nonmatches []CollectionMutation
		for rows.Next() {
			var routePrefix string
			l.must(rows.Scan(&routePrefix))
			nonmatches = append(nonmatches, m("devices", growthRecordID("devices", routePrefix, 7000+len(nonmatches)), 1, `{"owner":"u2","software":[{"name":"Else","version":"1"}]}`))
		}
		l.must(rows.Err())
		rows.Close()
		write("directory-relevant-all-routes", nonmatches...)
		settle()
		fresh, e = p.ReadRelationalContext(ctx, ns, "a", it)
		l.must(e)
		out, selective := run("directory-value-pruned", fresh, cases[0].Proposal)
		if len(nonmatches) != 31 || out.Count == nil || *out.Count != 1 || selective.Directory.PrunedNodes == 0 || len(selective.Directory.Slices) > 16 {
			t.Fatal("value directory oracle", out, selective.Directory)
		}
		joined, joinedPlan := run("directory-value-pruned-join", fresh, cases[2].Proposal)
		if len(joined.Records) != 0 {
			t.Fatal("nonmatching devices leaked into join", joined)
		}
		positiveJoin := cases[2].Proposal
		positiveJoin.Predicates = append([]CollectionPredicate(nil), positiveJoin.Predicates...)
		for i := range positiveJoin.Predicates {
			if positiveJoin.Predicates[i].Value == "8.6" {
				positiveJoin.Predicates[i].Value = "9"
			}
		}
		positive, positivePlan := run("directory-value-positive-join", fresh, positiveJoin)
		if len(positive.Records) != 1 || positive.Records[0].ID != "u2" || positive.Records[0].Body != body["users/u2"] {
			t.Fatal("pruned positive raw join", positive)
		}
		broad := cases[0].Proposal
		broad.Predicates = nil
		if _, e = p.PrepareCollectionQuery(ctx, ns, "a", "directory-broad-refused", fresh.View, it, broad); !errors.Is(e, ErrRelational) {
			t.Fatal("broad relevant-source budget was raised", e)
		}
		report["value_pruned_collection_directory"] = map[string]any{"populated_member_routes": len(nonmatches), "count": out.Count, "directory": selective.Directory, "pruning": selective.Pruning, "join_directory": joinedPlan.Directory, "join_pruning": joinedPlan.Pruning, "positive_join_directory": positivePlan.Directory, "positive_join_pruning": positivePlan.Pruning, "positive_join_records": len(positive.Records), "broad_query_refused": true, "scale_qualified": false}
		l.check("31_populated_relevant_member_routes_prune_before_16_slice_admission_with_exact_count_and_join")
	}
	// Mixed type inference remains explicit and refuses coercive comparisons.
	write("type-drift", m("devices", "d2", 2, `{"owner":"u2","software":[{"name":"Notepad++","version":8.6}]}`))
	settle()
	drift, e := p.ReadRelationalContext(ctx, ns, "a", it)
	l.must(e)
	if _, e = p.PrepareCollectionQuery(ctx, ns, "a", "drift", drift.View, it, cases[0].Proposal); !errors.Is(e, ErrRelational) {
		t.Fatal("numeric/string coercion admitted", e)
	}
	l.check("mixed_type_predicate_refused_instead_of_silently_coerced")
	if projected {
		auditProjectionCoverage(l, ns)
		if !t.Run("projection_coverage_publication", func(t *testing.T) { testProjectionCoveragePublication(t, ctx, p, q) }) {
			t.Fatal("coverage publication qualification failed")
		}
		l.check("transactional_coverage_matches_root_rows_through_rollback_retry_noop_replacement_delete_and_budget_overflow")
	}
}
