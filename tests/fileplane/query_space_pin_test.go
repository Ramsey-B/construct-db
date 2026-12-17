package fileplane

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestQuerySpacePartBindings(t *testing.T) {
	makePlan := func() *PreparedQuerySpace {
		ds := []QueryDomain{{"fp_1", strings.Repeat("0", 64), "g"}}
		return &PreparedQuerySpace{reader: "unique", tenant: "t", ownership: catalogHash(mustQueryDomains(ds)), domains: ds, parts: []*PreparedCollectionQuery{{namespace: "fp_1", tenant: "t", reader: "unique"}}}
	}
	if !validQuerySpaceParts(makePlan()) || validQuerySpaceParts(nil) {
		t.Fatal("valid/nil vector")
	}
	for _, mutate := range []func(*PreparedQuerySpace){
		func(a *PreparedQuerySpace) { a.reader = "" },
		func(a *PreparedQuerySpace) { a.ownership = "different" },
		func(a *PreparedQuerySpace) { a.domains[0].Upper = strings.Repeat("f", 64) },
		func(a *PreparedQuerySpace) { a.parts = nil },
		func(a *PreparedQuerySpace) { a.parts[0] = nil },
		func(a *PreparedQuerySpace) { a.parts[0].namespace = "fp_2" },
		func(a *PreparedQuerySpace) { a.parts[0].reader = "other-query" },
		func(a *PreparedQuerySpace) { a.parts[0].tenant = "other-tenant" },
	} {
		a := makePlan()
		mutate(a)
		if validQuerySpaceParts(a) {
			t.Fatal("invalid source binding accepted")
		}
	}
}

// Test-only activation after an explicit, quiescent fixture copy. This deliberately
// is NOT an implementation of online migration: no dirty-key capture, catch-up,
// restartable copy worker, automatic trigger, or proof of copy completeness.
func fixtureReplaceOwnership(ctx context.Context, p *Plane, space, tenant string, old, next []QueryDomain) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locks := append(append([]QueryDomain(nil), old...), next...)
	sort.Slice(locks, func(i, j int) bool { return locks[i].Namespace < locks[j].Namespace })
	for _, d := range locks {
		var epoch int64
		if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, d.Namespace).Scan(&epoch); err != nil {
			return err
		}
	}
	var ownership string
	if err = tx.QueryRowContext(ctx, `SELECT ownership FROM qualification.file_query_spaces WHERE space=$1 AND tenant=$2 FOR UPDATE`, space, tenant).Scan(&ownership); err != nil {
		return err
	}
	if ownership != catalogHash(mustQueryDomains(old)) {
		return ErrRelational
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_query_members WHERE space=$1`, space); err != nil {
		return err
	}
	for _, d := range next {
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_claims VALUES($1,$2,$3,$4)`, d.Namespace, space, d.Lower, d.Upper); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_members VALUES($1,$2,$3,$4)`, space, d.Namespace, d.Lower, d.Upper); err != nil {
			return err
		}
	}
	for _, d := range old {
		if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domains SET epoch=epoch+1 WHERE namespace=$1`, d.Namespace); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_query_spaces SET ownership=$2 WHERE space=$1`, space, catalogHash(mustQueryDomains(next))); err != nil {
		return err
	}
	return tx.Commit()
}

func TestComposeOwnershipPins(t *testing.T) {
	if os.Getenv("FILEPLANE_OWNERSHIP") != "1" {
		t.Skip("explicit ownership cutover qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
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
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	stamp := time.Now().UnixNano()
	tenant, space := fmt.Sprintf("ownership-%d", stamp), fmt.Sprintf("space-%d", stamp)
	zero, mid := strings.Repeat("0", 64), "8"+strings.Repeat("0", 63)
	parent := []QueryDomain{{fmt.Sprintf("fp_%d", stamp), zero, "g"}}
	children := []QueryDomain{{fmt.Sprintf("fp_%d", stamp+1), zero, mid}, {fmt.Sprintf("fp_%d", stamp+2), mid, "g"}}
	report := map[string]any{"profile": "ownership-pin-cutover-v1", "scale_qualified": false, "online_migration_implemented": false, "activation": "test-only-quiescent-fixture-copy", "model_calls": 0, "space": space}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	for _, d := range append(append([]QueryDomain(nil), parent...), children...) {
		defs := []StringProjection{{jsonprofile.Collection{TenantID: tenant, CollectionID: "devices"}, []string{`$["owner"]`, `$["software"][]["name"]`}, `$["software"]`}, {jsonprofile.Collection{TenantID: tenant, CollectionID: "users"}, []string{`$["external"]`}, ""}}
		_, err = p.CreateProjectedCollectionDomain(ctx, d.Namespace, []string{tenant}, 0, defs)
		l.must(err)
		l.must(p.EnableLifecycle(ctx, d.Namespace))
		l.must(p.RegisterCollections(ctx, d.Namespace, []jsonprofile.Collection{{TenantID: tenant, CollectionID: "devices"}, {TenantID: tenant, CollectionID: "users"}}))
	}
	l.must(p.RegisterQuerySpace(ctx, space, tenant, parent))
	idFor := func(i int, col string) string {
		for n := 0; n < 10000; n++ {
			id := fmt.Sprintf("%s-%d", col, n)
			h, _ := recordKeyHash(jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, RecordID: id})
			if h >= children[i].Lower && h < children[i].Upper {
				return id
			}
		}
		t.Fatal("fixture hash")
		return ""
	}
	write := func(ns, op string, mutations []CollectionMutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: mutations}, 1)
		l.must(e)
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
	}
	var all []CollectionMutation
	var perChild [2][]CollectionMutation
	for i := range children {
		perChild[i] = []CollectionMutation{
			{Tenant: tenant, Collection: "users", ID: idFor(i, "users"), Revision: 1, Body: fmt.Sprintf(" {\"external\":\"key-%d\"}\n", i)},
			{Tenant: tenant, Collection: "devices", ID: idFor(i, "devices"), Revision: 1, Body: fmt.Sprintf(`{"owner":"key-%d","software":[{"name":"Editor"},{"name":"Editor"}]}`, 1-i)},
		}
		all = append(all, perChild[i]...)
	}
	write(parent[0].Namespace, "seed", all)
	// Explicit static copy, kept out of the candidate API. Raw bytes and logical
	// revisions match; normal writes are quiescent during this fixture setup.
	for i, d := range children {
		write(d.Namespace, "fixture-copy", perChild[i])
	}
	settle := func(ds []QueryDomain) {
		for _, d := range ds {
			worker, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func(ns string) { done <- p.RunCollectionProfiler(worker, q, ns, 25*time.Millisecond, nil) }(d.Namespace)
			deadline := time.Now().Add(40 * time.Second)
			ready := false
			for time.Now().Before(deadline) {
				select {
				case e := <-done:
					stop()
					t.Fatal("profiler exited", e)
				default:
				}
				var pending int
				l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending')+(SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending')`, d.Namespace).Scan(&pending))
				if pending == 0 {
					ready = true
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			stop()
			<-done
			if !ready {
				t.Fatal("profile settle deadline")
			}
		}
	}
	settle(append(append([]QueryDomain(nil), parent...), children...))
	field := func(col, path string) string {
		page, e := p.ReadCatalog(ctx, parent[0].Namespace, CatalogRequest{Tenant: tenant, Collections: []string{col}, Limit: 16})
		l.must(e)
		for _, f := range page.Fields {
			if f.Field.Path == path {
				return f.Field.ID
			}
		}
		t.Fatal(path)
		return ""
	}
	r := CollectionRelation{ID: "owners", Left: "devices", Right: "users", LeftField: field("devices", `$["owner"]`), RightField: field("users", `$["external"]`)}
	proposal := CollectionQueryProposal{Status: "ready", Relation: r.ID, Result: "right_records", Predicates: []CollectionPredicate{{field("devices", `$["software"][]["name"]`), "Editor"}}}
	c, err := p.ReadQuerySpaceContext(ctx, space, tenant, r)
	l.must(err)
	old, err := p.PrepareQuerySpace(ctx, space, tenant, "same-label", c.View, r, proposal)
	l.must(err)
	before, err := p.ExecuteQuerySpace(ctx, q, old)
	l.must(err)
	if len(before.Records) != 2 {
		t.Fatal("initial oracle", before)
	}
	for _, rec := range before.Records {
		matched := false
		for _, m := range all {
			matched = matched || (m.Collection == "users" && m.ID == rec.ID && m.Body == rec.Body)
		}
		if !matched {
			t.Fatal("raw bytes changed")
		}
	}
	// Stop a second prepare after its local pin, immediately before final binding.
	racer := *old
	racer.reader = fmt.Sprintf("race-%d", stamp)
	part, err := p.prepareCollectionQuery(ctx, parent[0].Namespace, tenant, racer.reader, c.contexts[0].View, r, proposal, &c.RelationalContext)
	l.must(err)
	racer.parts = []*PreparedCollectionQuery{part}
	// Another reader's shared publication lock must not serialize this binding.
	readerTx, err := p.DB.BeginTx(ctx, nil)
	l.must(err)
	defer readerTx.Rollback()
	var epoch int64
	l.must(readerTx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR SHARE`, parent[0].Namespace).Scan(&epoch))
	bindCtx, stopBind := context.WithTimeout(ctx, 2*time.Second)
	err = p.bindQuerySpacePin(bindCtx, &racer)
	stopBind()
	l.must(err)
	l.must(readerTx.Rollback())
	_, err = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_query_space_pins WHERE reader=$1`, racer.reader)
	l.must(err)
	l.check("ownership_binding_uses_batched_shared_domain_locks_compatible_with_other_readers")
	l.must(fixtureReplaceOwnership(ctx, p, space, tenant, parent, children))
	if err = p.bindQuerySpacePin(ctx, &racer); !errors.Is(err, ErrRelational) {
		t.Fatal("mixed ownership prepare admitted", err)
	}
	if _, err = p.ExecuteQuerySpace(ctx, nil, &racer); !errors.Is(err, ErrRelational) {
		t.Fatal("unbound vector reached engine", err)
	}
	l.must(p.ReleaseQuerySpace(ctx, &racer))
	l.check("prepare_spanning_ownership_cutover_refuses_before_engine_and_releases_local_pin")
	// A new process/Plane can verify the durable binding; no in-process registry.
	reopened, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	l.must(err)
	defer reopened.DB.Close()
	historical, err := reopened.ExecuteQuerySpace(ctx, q, old)
	l.must(err)
	if !reflect.DeepEqual(historical.Records, before.Records) || historical.Ownership != before.Ownership || len(historical.Sources) != 1 {
		t.Fatal("historical ownership changed", historical)
	}
	l.check("durable_old_ownership_pin_returns_byte_identical_raw_records_after_parent_to_two_child_cutover")
	freshContext, err := p.ReadQuerySpaceContext(ctx, space, tenant, r)
	l.must(err)
	fresh, err := p.PrepareQuerySpace(ctx, space, tenant, "same-label", freshContext.View, r, proposal)
	l.must(err)
	current, err := p.ExecuteQuerySpace(ctx, q, fresh)
	l.must(err)
	if !reflect.DeepEqual(current.Records, before.Records) || current.Ownership == before.Ownership || len(current.Sources) != 2 {
		t.Fatal("new ownership cross-domain join", current)
	}
	l.must(p.ReleaseQuerySpace(ctx, fresh))
	for i, d := range children {
		owner, e := p.ResolveQueryDomain(ctx, space, perChild[i][0].key())
		l.must(e)
		if owner != d.Namespace {
			t.Fatal("old record routing retained", owner)
		}
	}
	l.check("fresh_queries_route_to_children_and_preserve_global_cross_domain_join_without_duplicates")
	base, err := soakBases(ctx, p, parent[0].Namespace)
	l.must(err)
	_, err = p.WriteCollection(ctx, CollectionPlan{Namespace: parent[0].Namespace, Operation: "retired-write", Base: base, Mutations: all}, 2)
	if !errors.Is(err, ErrCollectionAdmission) {
		t.Fatal("retired domain reopened legacy admission", err)
	}
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_collection_heads SET revision=revision+1 WHERE namespace=$1`, parent[0].Namespace)
	if err == nil {
		t.Fatal("legacy publisher bypassed retired ownership")
	}
	_, err = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_query_claims WHERE namespace=$1`, parent[0].Namespace)
	if err == nil {
		t.Fatal("ownership claim erased")
	}
	l.check("retired_owner_rejects_go_admission_database_publication_and_claim_erasure")
	del := perChild[0][0]
	del.Revision, del.Delete, del.Body = 2, true, ""
	write(children[0].Namespace, "delete-current", []CollectionMutation{del})
	settle(children)
	freshContext, err = p.ReadQuerySpaceContext(ctx, space, tenant, r)
	l.must(err)
	fresh, err = p.PrepareQuerySpace(ctx, space, tenant, "same-label", freshContext.View, r, proposal)
	l.must(err)
	current, err = p.ExecuteQuerySpace(ctx, q, fresh)
	l.must(err)
	historical, err = p.ExecuteQuerySpace(ctx, q, old)
	l.must(err)
	if len(current.Records) != 1 || !reflect.DeepEqual(historical.Records, before.Records) {
		t.Fatal("current delete contaminated historical ownership", current, historical)
	}
	report["historical_result"], report["current_result"] = historical, current
	l.check("post_cutover_delete_changes_new_answer_but_old_parent_pin_remains_repeatable")
	// Source and ownership metadata tampering must not fall back to live routing.
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_query_space_sources SET route_version=route_version+1 WHERE reader=$1`, fresh.reader)
	l.must(err)
	if _, err = p.ExecuteQuerySpace(ctx, nil, fresh); !errors.Is(err, ErrRelational) {
		t.Fatal("changed source vector reached engine", err)
	}
	l.must(p.ReleaseQuerySpace(ctx, fresh))
	missing, err := p.PrepareQuerySpace(ctx, space, tenant, "same-label", freshContext.View, r, proposal)
	l.must(err)
	_, err = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_query_space_pins WHERE reader=$1`, missing.reader)
	l.must(err)
	if _, err = p.ExecuteQuerySpace(ctx, nil, missing); !errors.Is(err, ErrRelational) {
		t.Fatal("missing ownership pin reached engine", err)
	}
	l.must(p.ReleaseQuerySpace(ctx, missing))
	// A local pin disappearing before final binding rolls back even the source
	// rows inserted earlier in the same transaction. No partial durable vector.
	partial, err := p.PrepareQuerySpace(ctx, space, tenant, "same-label", freshContext.View, r, proposal)
	l.must(err)
	_, err = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_query_space_pins WHERE reader=$1`, partial.reader)
	l.must(err)
	l.must(p.ReleasePin(ctx, partial.parts[1].namespace, partial.reader))
	if err = p.bindQuerySpacePin(ctx, partial); !errors.Is(err, ErrRelational) {
		t.Fatal("partial durable vector admitted", err)
	}
	var partialPins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_query_space_pins WHERE reader=$1`, partial.reader).Scan(&partialPins))
	if partialPins != 0 {
		t.Fatal("failed binding was not atomic")
	}
	l.must(p.ReleaseQuerySpace(ctx, partial))
	l.check("last_source_disappearing_during_binding_rolls_back_entire_durable_ownership_vector")
	l.must(p.ReleasePin(ctx, old.parts[0].namespace, old.reader))
	if _, err = p.ExecuteQuerySpace(ctx, nil, old); !errors.Is(err, ErrRelational) {
		t.Fatal("missing historical source reached engine", err)
	}
	l.must(p.ReleaseQuerySpace(ctx, old))
	l.must(p.ReleaseQuerySpace(ctx, old))
	var pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_query_space_pins WHERE space=$1`, space).Scan(&pins))
	if pins != 0 {
		t.Fatal("ownership pin leak", pins)
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=ANY($1::text[])`, []string{parent[0].Namespace, children[0].Namespace, children[1].Namespace}).Scan(&pins))
	if pins != 0 {
		t.Fatal("local pin leak", pins)
	}
	l.check("missing_ownership_missing_source_and_modified_vector_refuse_before_engine_with_retry_safe_cleanup")
}
