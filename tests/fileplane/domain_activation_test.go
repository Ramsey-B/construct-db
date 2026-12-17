package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func qualifyMigrationActivation(l *live, id, space, tenant, source string, children []QueryDomain, want map[jsonprofile.RecordKey]CollectionMutation, write func(string, []CollectionMutation)) {
	t, ctx, p, q := l.t, l.ctx, l.p, l.q
	refuse := func(label string) {
		t.Helper()
		if _, err := p.ActivateDomainMigration(ctx, id); !errors.Is(err, ErrMigrationNotReady) {
			t.Fatal(label, err)
		}
	}
	refuse("unprofiled targets activated")
	// The crash/replacement fixture leaves the source at its eight-file limit.
	// Exercise the existing bounded rebuild before adding another physical write;
	// this is explicit fixture maintenance, not a new automatic capacity claim.
	base, err := soakBases(ctx, p, source)
	l.must(err)
	maintenance := SliceMaintenancePlan{source, "activation-source-rebuild", routeSlice(tenant, ""), base}
	l.must(p.StageSliceRebuild(ctx, q, maintenance, 1))
	l.must(p.AdoptSliceRebuild(ctx, maintenance, 1))
	_, err = p.CloseLifecycleOperation(ctx, source, maintenance.Operation, 1)
	l.must(err)
	// Force the matching pair onto opposite physical ownership ranges.
	other := want[jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: "other"}, RecordID: "opaque/0"}]
	otherHash, _ := recordKeyHash(other.key())
	var selected CollectionMutation
	var code string
	for key, m := range want {
		h, _ := recordKeyHash(key)
		if m.Collection == "objects" && !m.Delete && (h < children[0].Upper) != (otherHash < children[0].Upper) {
			var body map[string]any
			l.must(json.Unmarshal([]byte(m.Body), &body))
			if s, ok := body["code"].(string); ok {
				selected, code = m, s
				break
			}
		}
	}
	if selected.ID == "" {
		t.Fatal("missing cross-child fixture")
	}
	other.Revision++
	body, _ := json.Marshal(map[string]string{"code": code})
	other.Body = string(body)
	write("activation-join", []CollectionMutation{other})
	refuse("dirty source activated")
	catchUp := func() {
		for i := 0; i < 16; i++ {
			s, err := p.ReadDomainMigrationStatus(ctx, id)
			l.must(err)
			if s.CaughtUp {
				return
			}
			_, err = p.DomainMigrationStep(ctx, q, id)
			l.must(err)
		}
		t.Fatal("catch-up did not settle")
	}
	catchUp()
	settle := func(ns string) {
		workerCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- p.RunCollectionProfiler(workerCtx, q, ns, 25*time.Millisecond, nil) }()
		defer func() { stop(); <-done }()
		for until := time.Now().Add(40 * time.Second); time.Now().Before(until); {
			var pending bool
			l.must(p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending') OR EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending')`, ns).Scan(&pending))
			if !pending {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("profiling deadline", ns)
	}
	for _, ns := range []string{source, children[0].Namespace, children[1].Namespace} {
		settle(ns)
	}
	// Incomplete selected-column evidence and generation drift must both refuse.
	ns := children[0].Namespace
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_projection_coverage SET incomplete=1 WHERE namespace=$1 AND collection='objects'`, ns)
	l.must(err)
	refuse("incomplete projection activated")
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_projection_coverage SET incomplete=0 WHERE namespace=$1 AND collection='objects'`, ns)
	l.must(err)
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_projection_coverage_domains SET generation=generation+1 WHERE namespace=$1`, ns)
	l.must(err)
	refuse("stale coverage generation activated")
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_projection_coverage_domains SET generation=generation-1 WHERE namespace=$1`, ns)
	l.must(err)
	l.check("activation_refuses_pending_copy_dirty_queue_unready_catalog_and_incomplete_or_stale_projection_coverage")
	// A logical-only admission has no physical active_op or file intents. It
	// must still block activation until its receipt and dirty revision commit.
	selected.Revision++
	base, err = soakBases(ctx, p, source)
	l.must(err)
	plan := CollectionPlan{Namespace: source, Operation: "activation-admitted", Base: base, Mutations: []CollectionMutation{selected}}
	_, err = p.admitCollection(ctx, plan, 1)
	l.must(err)
	refuse("admitted logical write activated")
	write(plan.Operation, plan.Mutations)
	refuse("new logical revision skipped")
	catchUp()
	l.check("unresolved_logical_only_admission_blocks_switch_then_exact_revision_catches_up")
	field := func(collection string) string {
		page, e := p.ReadCatalog(ctx, source, CatalogRequest{Tenant: tenant, Collections: []string{collection}, Limit: 16})
		l.must(e)
		for _, f := range page.Fields {
			if f.Field.Path == `$["code"]` {
				return f.Field.ID
			}
		}
		t.Fatal("missing code field", collection)
		return ""
	}
	relation := CollectionRelation{ID: "same-code", Left: "other", Right: "objects", LeftField: field("other"), RightField: field("objects")}
	proposal := CollectionQueryProposal{Status: "ready", Relation: relation.ID, Result: "right_records", Predicates: []CollectionPredicate{{Field: relation.LeftField, Value: code}}}
	prepare := func() *PreparedQuerySpace {
		c, e := p.ReadQuerySpaceContext(ctx, space, tenant, relation)
		l.must(e)
		prepared, e := p.PrepareQuerySpace(ctx, space, tenant, "activation-reader", c.View, relation, proposal)
		l.must(e)
		return prepared
	}
	old := prepare()
	defer p.ReleaseQuerySpace(ctx, old)
	before, err := p.ExecuteQuerySpace(ctx, q, old)
	l.must(err)
	if len(before.Records) != 1 || before.Records[0].ID != selected.ID || before.Records[0].Body != selected.Body {
		t.Fatal("pre-switch join oracle", before)
	}
	interrupted := errors.New("activation interrupted before ownership publication")
	if _, e := p.activateDomainMigration(ctx, id, func() error { return interrupted }); !errors.Is(e, interrupted) {
		t.Fatal("activation interruption", e)
	}
	currentOwner, err := p.ResolveQueryDomain(ctx, space, selected.key())
	l.must(err)
	if currentOwner != source {
		t.Fatal("interrupted transaction changed ownership")
	}
	l.check("interrupted_activation_rolls_back_without_changing_ownership_or_pins")
	// Pause activation while it owns all publication locks. A real write using
	// the old domain must block there and then refuse, never slip behind catch-up.
	selected.Revision++
	plan.Operation, plan.Mutations = "activation-racing-write", []CollectionMutation{selected}
	racing := make(chan error, 1)
	receipt, err := p.activateDomainMigration(ctx, id, func() error {
		go func() { _, e := p.WriteCollection(ctx, plan, 1); racing <- e }()
		for until := time.Now().Add(2 * time.Second); time.Now().Before(until); {
			var waiting bool
			if e := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE '%file_collection_authority%')`).Scan(&waiting); e != nil {
				return e
			}
			if waiting {
				return nil
			}
			time.Sleep(10 * time.Millisecond)
		}
		return fmt.Errorf("write did not reach cutover lock")
	})
	l.must(err)
	if e := <-racing; !errors.Is(e, ErrCollectionAdmission) {
		t.Fatal("old owner write escaped switch", e)
	}
	again, err := p.ActivateDomainMigration(ctx, id)
	l.must(err)
	if !reflect.DeepEqual(again, receipt) {
		t.Fatal("activation replay changed receipt")
	}
	l.check("atomic_activation_fences_a_blocked_concurrent_old_owner_write_and_replays_durable_receipt")
	after, err := p.ExecuteQuerySpace(ctx, q, old)
	l.must(err)
	if !reflect.DeepEqual(after.Records, before.Records) || after.Ownership != before.Ownership {
		t.Fatal("old pin changed", after)
	}
	fresh := prepare()
	after, err = p.ExecuteQuerySpace(ctx, q, fresh)
	l.must(err)
	if !reflect.DeepEqual(after.Records, before.Records) || after.Ownership == before.Ownership || len(after.Sources) != 2 {
		t.Fatal("new cross-domain join changed", after)
	}
	l.must(p.ReleaseQuerySpace(ctx, fresh))
	l.check("old_pin_returns_exact_parent_raw_bytes_and_new_query_executes_cross_child_join_without_duplicates")
	owner, err := p.ResolveQueryDomain(ctx, space, selected.key())
	l.must(err)
	base, err = soakBases(ctx, p, owner)
	l.must(err)
	var epoch int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1`, owner).Scan(&epoch))
	_, err = p.WriteCollection(ctx, CollectionPlan{Namespace: owner, Operation: "after-activation", Base: base, Mutations: []CollectionMutation{selected}}, epoch)
	l.must(err)
	head, err := p.ReadCollectionHead(ctx, owner, selected.key())
	l.must(err)
	if head.Revision != selected.Revision {
		t.Fatal("new owner revision")
	}
	for i := 0; i < 3; i++ {
		worked, e := p.DomainMigrationStep(ctx, nil, id)
		l.must(e)
		if worked {
			t.Fatal("activated worker still copying")
		}
	}
	l.check("post_switch_write_routes_to_child_and_activated_copy_worker_is_idle")
	// Enroll a second split, then leave copying, profiling and activation to the
	// controller. Retrying the first job must still return its historical receipt.
	var parent QueryDomain
	for _, d := range children {
		if d.Namespace == owner {
			parent = d
		}
	}
	mid := "4" + strings.Repeat("0", 63)
	if parent.Lower != zeroQueryKey {
		mid = "c" + strings.Repeat("0", 63)
	}
	stamp := time.Now().UnixNano()
	next := []QueryDomain{{fmt.Sprintf("fp_%d", stamp), parent.Lower, mid}, {fmt.Sprintf("fp_%d", stamp+1), mid, parent.Upper}}
	for _, d := range next {
		defs := []StringProjection{{jsonprofile.Collection{TenantID: tenant, CollectionID: "objects"}, []string{`$["code"]`}, ""}, {jsonprofile.Collection{TenantID: tenant, CollectionID: "other"}, []string{`$["code"]`}, ""}}
		_, err = p.CreateProjectedCollectionDomain(ctx, d.Namespace, []string{tenant}, 0, defs)
		l.must(err)
		l.must(p.EnableLifecycle(ctx, d.Namespace))
		l.must(p.RegisterCollections(ctx, d.Namespace, []jsonprofile.Collection{defs[0].Scope, defs[1].Scope}))
	}
	nextID := id + "-next"
	l.must(p.BeginDomainMigration(ctx, nextID, space, owner, next))
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- p.RunDomainMigrationWithActivation(workerCtx, q, nextID, 25*time.Millisecond, nil) }()
	activated := false
	for until := time.Now().Add(40 * time.Second); time.Now().Before(until); {
		status, e := p.ReadDomainMigrationStatus(ctx, nextID)
		l.must(e)
		if status.Phase == "activated" {
			activated = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	stop()
	<-done
	if !activated {
		t.Fatal("automatic activation deadline")
	}
	again, err = p.ActivateDomainMigration(ctx, id)
	l.must(err)
	if !reflect.DeepEqual(again, receipt) {
		t.Fatal("historical activation receipt changed after second split")
	}
	fresh = prepare()
	after, err = p.ExecuteQuerySpace(ctx, q, fresh)
	l.must(err)
	if !reflect.DeepEqual(after.Records, before.Records) || len(after.Sources) != 3 {
		t.Fatal("second split changed global join", after)
	}
	l.must(p.ReleaseQuerySpace(ctx, fresh))
	proposal.Result = "right_count"
	fresh = prepare()
	counted, err := p.ExecuteQuerySpace(ctx, q, fresh)
	l.must(err)
	if counted.Count == nil || *counted.Count != 1 {
		t.Fatal("second split changed global related-record count", counted)
	}
	l.must(p.ReleaseQuerySpace(ctx, fresh))
	l.check("autonomous_controller_copies_profiles_and_activates_second_split_preserving_global_join_and_first_receipt")
}
