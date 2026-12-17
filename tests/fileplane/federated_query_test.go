package fileplane

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestQueryDomainCoverage(t *testing.T) {
	zero := strings.Repeat("0", 64)
	mid := "8" + strings.Repeat("0", 63)
	good := []QueryDomain{{"fp_2", mid, "g"}, {"fp_1", zero, mid}}
	if _, e := validateQueryDomains(good); e != nil {
		t.Fatal(e)
	}
	for _, bad := range [][]QueryDomain{nil, {{"fp_1", mid, "g"}}, {{"fp_1", zero, mid}}, {{"fp_1", zero, "g"}, {"fp_2", mid, "g"}}, {{"fp_1", zero, mid}, {"fp_1", mid, "g"}}, {{"bad;drop", zero, "g"}}, make([]QueryDomain, 65)} {
		if _, e := validateQueryDomains(bad); e == nil {
			t.Fatal("unsafe domain coverage", bad)
		}
	}
	if _, e := validateQueryDomains([]QueryDomain{{"fp_1", zero, "A" + strings.Repeat("0", 63)}, {"fp_2", "A" + strings.Repeat("0", 63), "g"}}); e == nil {
		t.Fatal("uppercase boundary")
	}
}

func TestComposeFederatedQuery(t *testing.T) {
	if os.Getenv("FILEPLANE_FEDERATED") != "1" {
		t.Skip("explicit multi-domain qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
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
	_, e = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(e)
	stamp := time.Now().UnixNano()
	tenant := fmt.Sprintf("federated-%d", stamp)
	space := "space-" + tenant
	report := map[string]any{"profile": "cross-domain-collection-query-v1", "scale_qualified": false, "model_calls": 0, "space": space, "source_domain_limit": querySpaceSources, "selected_input_file_limit": 32, "selected_input_byte_limit": 8 << 20}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	var ds []QueryDomain
	for i := 0; i < 4; i++ {
		ns := fmt.Sprintf("fp_%d", stamp+int64(i))
		paths := []string{`$["owner"]`, `$["software"][]["name"]`, `$["software"][]["version"]`}
		if i%2 == 1 {
			paths = []string{paths[2], paths[0], paths[1]}
		}
		defs := []StringProjection{{jsonprofile.Collection{TenantID: tenant, CollectionID: "devices"}, paths, `$["software"]`}, {jsonprofile.Collection{TenantID: tenant, CollectionID: "users"}, []string{`$["external"]`}, ""}}
		_, e = p.CreateProjectedCollectionDomain(ctx, ns, []string{tenant}, 0, defs)
		l.must(e)
		l.must(p.EnableLifecycle(ctx, ns))
		l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: tenant, CollectionID: "devices"}, {TenantID: tenant, CollectionID: "users"}}))
		lo := fmt.Sprintf("%x", i*4) + strings.Repeat("0", 63)
		hi := "g"
		if i < 3 {
			hi = fmt.Sprintf("%x", (i+1)*4) + strings.Repeat("0", 63)
		}
		ds = append(ds, QueryDomain{ns, lo, hi})
	}
	l.must(p.RegisterQuerySpace(ctx, space, tenant, ds))
	if e = p.RegisterQuerySpace(ctx, space+"-overlap", tenant, ds); e == nil {
		t.Fatal("mutable/reused ownership accepted")
	}
	idFor := func(i int, col, label string) string {
		for n := 0; n < 10000; n++ {
			id := fmt.Sprintf("%s-%d", label, n)
			h, _ := recordKeyHash(jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, RecordID: id})
			if h >= ds[i].Lower && h < ds[i].Upper {
				return id
			}
		}
		t.Fatal("record hash fixture")
		return ""
	}
	write := func(ns, op string, ms ...CollectionMutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}, 1)
		l.must(e)
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
	}
	mut := func(col, id, body string, rev int64) CollectionMutation {
		return CollectionMutation{Tenant: tenant, Collection: col, ID: id, Body: body, Revision: rev, Delete: body == ""}
	}
	var userIDs []string
	wantBodies := map[string]string{}
	for i, d := range ds {
		uid := idFor(i, "users", "user")
		owner, e := p.ResolveQueryDomain(ctx, space, jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: "users"}, RecordID: uid})
		l.must(e)
		if owner != d.Namespace {
			t.Fatal("indexed record ownership resolution", owner, d)
		}
		userIDs = append(userIDs, uid)
		body := fmt.Sprintf(" {\"external\":\"key-%d\",\"label\":\"User %d\"}\n", i, i)
		wantBodies[uid] = body
		device := fmt.Sprintf(`{"owner":"key-%d","software":[{"name":"Editor","version":"1"},{"name":"Editor","version":"1"}]}`, (i+1)%4)
		write(d.Namespace, "seed", mut("users", uid, body, 1), mut("devices", idFor(i, "devices", "device-a"), device, 1), mut("devices", idFor(i, "devices", "device-b"), device, 1), mut("devices", idFor(i, "devices", "trap"), `{"owner":"missing","software":[{"name":"Editor","version":"2"},{"name":"Other","version":"1"}]}`, 1))
	}
	settle := func() {
		for _, d := range ds {
			worker, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func(ns string) { done <- p.RunCollectionProfiler(worker, q, ns, 25*time.Millisecond, nil) }(d.Namespace)
			deadline := time.Now().Add(30 * time.Second)
			ready := false
			for time.Now().Before(deadline) {
				select {
				case workerErr := <-done:
					stop()
					t.Fatal("profiler exited before settling", workerErr)
				default:
				}
				var pending int
				l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending')+(SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending')`, d.Namespace).Scan(&pending))
				if pending == 0 {
					ready = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			stop()
			<-done
			if !ready {
				t.Fatal("catalog settle deadline")
			}
		}
	}
	settle()
	// A routed mutation and the database publication guard both refuse the
	// same record in a second domain, so UNION ALL cannot double-count it.
	base, e := soakBases(ctx, p, ds[1].Namespace)
	l.must(e)
	_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ds[1].Namespace, Operation: "wrong-owner", Base: base, Mutations: []CollectionMutation{mut("users", userIDs[0], wantBodies[userIDs[0]], 2)}}, 1)
	if !errors.Is(e, ErrCollectionAdmission) {
		t.Fatal("wrong-domain write accepted", e)
	}
	_, e = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_collection_heads(namespace,key_hash,tenant,collection,record_id,revision,payload_revision,content_hash,content_bytes,deleted) SELECT $1,key_hash,tenant,collection,record_id,revision,payload_revision,content_hash,content_bytes,deleted FROM qualification.file_collection_heads WHERE namespace=$2 AND record_id=$3`, ds[1].Namespace, ds[0].Namespace, userIDs[0])
	if e == nil {
		t.Fatal("old-publisher ownership bypass")
	}
	l.check("complete_disjoint_hash_ownership_fences_wrong_domain_and_legacy_head_publication")
	field := func(col, path string) string {
		page, e := p.ReadCatalog(ctx, ds[0].Namespace, CatalogRequest{Tenant: tenant, Collections: []string{col}, Limit: 16})
		l.must(e)
		for _, f := range page.Fields {
			if f.Field.Path == path {
				return f.Field.ID
			}
		}
		t.Fatal(path)
		return ""
	}
	r := CollectionRelation{ID: "ownership", Left: "devices", Right: "users", LeftField: field("devices", `$["owner"]`), RightField: field("users", `$["external"]`)}
	proposal := CollectionQueryProposal{Status: "ready", Relation: r.ID, Result: "right_records", Predicates: []CollectionPredicate{{field("devices", `$["software"][]["name"]`), "Editor"}, {field("devices", `$["software"][]["version"]`), "1"}}}
	context, e := p.ReadQuerySpaceContext(ctx, space, tenant, r)
	l.must(e)
	for _, d := range ds {
		c, e := p.ReadRelationalContext(ctx, d.Namespace, tenant, r)
		l.must(e)
		a, e := p.PrepareCollectionQuery(ctx, d.Namespace, tenant, "local-control", c.View, r, proposal)
		l.must(e)
		out, e := p.ExecuteCollectionQuery(ctx, q, a)
		l.must(e)
		l.must(p.ReleasePin(ctx, d.Namespace, "local-control"))
		if len(out.Records) != 0 {
			t.Fatal("fixture join was not cross-domain")
		}
	}
	old, e := p.PrepareQuerySpace(ctx, space, tenant, "global-old", context.View, r, proposal)
	l.must(e)
	out, e := p.ExecuteQuerySpace(ctx, q, old)
	l.must(e)
	if !out.Complete || len(out.Records) != 4 || len(out.Sources) != 4 || out.Consistency != "pinned-source-vector-not-global-atomic" {
		t.Fatal("global join oracle", out)
	}
	for _, rec := range out.Records {
		if wantBodies[rec.ID] != rec.Body {
			t.Fatal("raw bytes changed")
		}
	}
	report["initial_plan"] = old
	report["initial_result"] = out
	l.check("four_zero_local_joins_become_four_exact_global_raw_records_with_cross_domain_semijoin")
	for _, tc := range []struct {
		kind string
		want int64
	}{{"left_count", 8}, {"right_count", 4}} {
		v := proposal
		v.Result = tc.kind
		a, e := p.PrepareQuerySpace(ctx, space, tenant, tc.kind, context.View, r, v)
		l.must(e)
		out, e := p.ExecuteQuerySpace(ctx, q, a)
		l.must(e)
		l.must(p.ReleaseQuerySpace(ctx, a))
		if out.Count == nil || *out.Count != tc.want {
			t.Fatal("count/array/fanout oracle", tc, out)
		}
	}
	l.check("global_record_counts_preserve_same_element_arrays_and_deduplicate_join_fanout_with_reordered_slots")
	// A separate physical domain grows 32 publication generations. No selected
	// source metadata/manifest list incorporates its files or snapshots.
	noise := fmt.Sprintf("fp_%d", stamp+10)
	_, e = p.CreateCollectionDomain(ctx, noise, []string{tenant}, 0)
	l.must(e)
	l.must(p.EnableLifecycle(ctx, noise))
	l.must(p.RegisterCollections(ctx, noise, []jsonprofile.Collection{{TenantID: tenant, CollectionID: "noise"}}))
	var growth []map[string]any
	for i := 0; i < 32; i++ {
		write(noise, fmt.Sprintf("noise-%d", i), mut("noise", fmt.Sprint(i), fmt.Sprintf(`{"id":"%d","data":"unrelated"}`, i), 1))
		if i == 0 || i == 7 || i == 31 {
			var trace *objectTrace
			if i == 31 {
				trace, e = startObjectTrace(ctx, os.Getenv("FILEPLANE_S3"))
				l.must(e)
				defer trace.close()
				l.must(trace.barrier(ctx))
			}
			a, e := p.PrepareQuerySpace(ctx, space, tenant, fmt.Sprintf("noise-probe-%d", i), context.View, r, proposal)
			l.must(e)
			v, e := p.ExecuteQuerySpace(ctx, q, a)
			l.must(e)
			l.must(p.ReleaseQuerySpace(ctx, a))
			if !reflect.DeepEqual(v.Records, out.Records) || a.InventoryOpens != old.InventoryOpens || a.InventoryBytes != old.InventoryBytes || a.InputBytes != old.InputBytes {
				t.Fatal("unrelated domain expanded selected planning")
			}
			if trace != nil {
				l.must(trace.barrier(ctx))
				metadata, data, unrelated := 0, 0, 0
				trace.mu.Lock()
				traceErr := trace.err
				for _, ev := range trace.events {
					h := ev.HTTP
					if h.Request.Method != "GET" && h.Request.Method != "HEAD" {
						continue
					}
					path, decodeErr := url.PathUnescape(h.Request.Path)
					if decodeErr != nil {
						traceErr = decodeErr
						continue
					}
					if strings.HasPrefix(path, "/distributed-probe/warehouse/"+noise+".db/") {
						unrelated++
					}
					for _, d := range ds {
						if strings.HasPrefix(path, "/distributed-probe/warehouse/"+d.Namespace+".db/") {
							if strings.HasSuffix(path, ".parquet") {
								data++
							} else {
								metadata++
							}
						}
					}
				}
				trace.mu.Unlock()
				trace.close()
				l.must(traceErr)
				if metadata == 0 || data == 0 || unrelated != 0 {
					t.Fatal("native source isolation trace", metadata, data, unrelated)
				}
				report["selected_query_object_trace"] = map[string]any{"metadata_reads": metadata, "data_reads": data, "unrelated_domain_reads": unrelated, "readiness_and_drain_observed": true, "observational_not_lossless": true}
			}
			b, e := soakBases(ctx, p, noise)
			l.must(e)
			meta, _, e := p.maintenanceMetadata(ctx, b["items"])
			l.must(e)
			growth = append(growth, map[string]any{"unrelated_publications": i + 1, "unrelated_snapshots": len(meta.Snapshots()), "selected_plan": a, "engine_stats": v.Stats})
		}
	}
	report["unrelated_domain_growth"] = growth
	l.check("unrelated_physical_domain_growth_does_not_expand_selected_source_manifest_work_or_answers")
	write(ds[1].Namespace, "delete-user", mut("users", userIDs[1], "", 2))
	if _, e = p.PrepareQuerySpace(ctx, space, tenant, "stale", context.View, r, proposal); e == nil {
		t.Fatal("stale global catalog admitted")
	}
	historical, e := p.ExecuteQuerySpace(ctx, q, old)
	l.must(e)
	if !reflect.DeepEqual(historical.Records, out.Records) {
		t.Fatal("cross-domain pinned historical changed")
	}
	settle()
	fresh, e := p.ReadQuerySpaceContext(ctx, space, tenant, r)
	l.must(e)
	a, e := p.PrepareQuerySpace(ctx, space, tenant, "fresh", fresh.View, r, proposal)
	l.must(e)
	now, e := p.ExecuteQuerySpace(ctx, q, a)
	l.must(e)
	if len(now.Records) != 3 {
		t.Fatal("cross-domain delete", now)
	}
	l.must(p.ReleaseQuerySpace(ctx, a))
	l.check("source_vector_preserves_historical_raw_join_after_remote_delete_and_new_view_returns_three")
	l.must(p.ReleasePin(ctx, old.parts[1].namespace, old.parts[1].reader))
	if _, e = p.ExecuteQuerySpace(ctx, nil, old); !errors.Is(e, ErrRelational) {
		t.Fatal("missing source pin reached engine", e)
	}
	l.must(p.ReleaseQuerySpace(ctx, old))
	reused, e := p.PrepareQuerySpace(ctx, space, tenant, "global-old", fresh.View, r, proposal)
	l.must(e)
	l.must(p.ReleaseQuerySpace(ctx, old))
	stillLive, e := p.ExecuteQuerySpace(ctx, q, reused)
	l.must(e)
	if len(stillLive.Records) != 3 {
		t.Fatal("cleanup retry released reused request label")
	}
	l.must(p.ReleaseQuerySpace(ctx, reused))
	software := strings.TrimSuffix(strings.Repeat(`{"name":"Other","version":"2"},`, 65), ",")
	write(ds[3].Namespace, "coverage-overflow", mut("devices", idFor(3, "devices", "overflow"), `{"owner":"missing","software":[`+software+`]}`, 1))
	settle()
	badCoverage, e := p.ReadQuerySpaceContext(ctx, space, tenant, r)
	l.must(e)
	if _, e = p.PrepareQuerySpace(ctx, space, tenant, "incomplete-last-source", badCoverage.View, r, proposal); !errors.Is(e, ErrRelational) {
		t.Fatal("incomplete last domain returned a partial plan", e)
	}
	var namespaces []string
	for _, d := range ds {
		namespaces = append(namespaces, d.Namespace)
	}
	var pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=ANY($1::text[])`, namespaces).Scan(&pins))
	if pins != 0 {
		t.Fatal("failed multi-domain preparation leaked pins", pins)
	}
	l.check("last_domain_incomplete_projection_refuses_whole_query_releases_prior_pins_and_cleanup_is_retry_safe")
	if _, e = p.ReadQuerySpaceContext(ctx, space, "other-tenant", r); !errors.Is(e, ErrRelational) {
		t.Fatal("cross-tenant query space", e)
	}
	// Remove the last domain from the live registry without changing its immutable
	// ownership digest: preparation must not label this partial scope complete.
	_, e = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_query_members WHERE namespace=$1`, ds[3].Namespace)
	l.must(e)
	if _, e = p.ReadQuerySpaceContext(ctx, space, tenant, r); !errors.Is(e, ErrRelational) {
		t.Fatal("incomplete ownership accepted", e)
	}
	_, e = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_query_members VALUES($1,$2,$3,$4)`, space, ds[3].Namespace, ds[3].Lower, ds[3].Upper)
	l.must(e)
	l.check("missing_pin_incomplete_ownership_and_foreign_tenant_fail_before_engine_entry")
}
