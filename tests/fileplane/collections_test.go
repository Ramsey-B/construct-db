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

func TestCollectionPlan(t *testing.T) {
	plan := CollectionPlan{Namespace: "fp_1", Operation: "write", Base: map[string]string{"raw": "raw", "items": "items"}, Mutations: []CollectionMutation{
		{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: ` [1,null,{"items":"not a fixture array"}] `},
		{Tenant: "a", Collection: "other", ID: "id", Revision: 1, Body: `{"owner":42,"account":[],"items":false}`},
		{Tenant: "b", Collection: "c", ID: "id", Revision: 1, Body: `9007199254740993`},
	}}
	ms, err := plan.mutations()
	if err != nil || len(ms) != 3 {
		t.Fatal(ms, err)
	}
	d, err := plan.digest()
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*CollectionPlan){
		func(p *CollectionPlan) { p.Mutations[0].Collection = "else" },
		func(p *CollectionPlan) { p.Mutations[0].Tenant = "else" },
		func(p *CollectionPlan) { p.Mutations[0].ID = "else" },
		func(p *CollectionPlan) { p.Mutations[0].Body = "true" },
		func(p *CollectionPlan) { p.Operation = "else" },
	} {
		copy := plan
		copy.Mutations = append([]CollectionMutation(nil), plan.Mutations...)
		change(&copy)
		got, e := copy.digest()
		if e != nil || got == d {
			t.Fatal("unbound digest", e)
		}
	}
	for _, m := range []CollectionMutation{
		{Tenant: "", Collection: "c", ID: "id", Revision: 1, Body: "null"},
		{Tenant: "a", Collection: "", ID: "id", Revision: 1, Body: "null"},
		{Tenant: "a", Collection: "c", ID: "\x00", Revision: 1, Body: "null"},
		{Tenant: "a", Collection: "c", ID: "id", Revision: 0, Body: "null"},
		{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: "{} {}"},
		{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: "null", Delete: true},
		{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: `"` + strings.Repeat("x", 4<<20) + `"`},
	} {
		copy := plan
		copy.Mutations = []CollectionMutation{m}
		if _, err := copy.digest(); err == nil {
			t.Fatal("accepted invalid mutation")
		}
	}
	copy := plan
	copy.Mutations = append(append([]CollectionMutation(nil), plan.Mutations...), plan.Mutations[0])
	if _, err := copy.digest(); err == nil {
		t.Fatal("duplicate revision")
	}
	copy.Mutations[len(copy.Mutations)-1].Revision = 2
	copy.Mutations[len(copy.Mutations)-1].Delete = true
	copy.Mutations[len(copy.Mutations)-1].Body = ""
	ms, err = copy.mutations()
	if err != nil || len(ms) != 3 || !ms[0].Delete {
		t.Fatal("replacement coalescing", ms, err)
	}
	if collectionRouteHash("ab", "c") == collectionRouteHash("a", "bc") {
		t.Fatal("ambiguous routing")
	}
	if collectionRouteHash("雪", "é") != routeHash("3:雪2:é") {
		t.Fatal("UTF8 byte framing")
	}
	for _, body := range []string{"null", "true", "42", `"hi"`, `[]`, `{}`, `{"items":false}`, `{"same":1,"same":2}`, `"\ud800"`} {
		copy := plan
		copy.Mutations = []CollectionMutation{{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: body}}
		ms, err := copy.mutations()
		if err != nil || ms[0].Body != body {
			t.Fatal("raw acceptance must not depend on profiler", body, err)
		}
	}
}

func TestComposeCollections(t *testing.T) {
	if os.Getenv("FILEPLANE_COLLECTIONS") != "1" {
		t.Skip("explicit collection storage qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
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
	report := map[string]any{"profile": "collection-raw-storage", "scale_qualified": false, "collection_identity_in_writer": true, "generic_collection_api": false, "generic_projections": false, "persistent_profile_jobs": false, "model_calls": 0}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	_, err = p.CreateCollectionDomain(ctx, ns, []string{"a", "b"}, 0)
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	type growth struct{ Collections, Tables, Routes int }
	var ladder []growth
	registered := 0
	for _, n := range []int{1, 16, 256, 4096} {
		for registered < n {
			var scopes []jsonprofile.Collection
			for i := registered; i < min(registered+256, n); i++ {
				scopes = append(scopes, jsonprofile.Collection{TenantID: "a", CollectionID: fmt.Sprintf("c-%04d", i)})
			}
			l.must(p.RegisterCollections(ctx, ns, scopes))
			registered += len(scopes)
		}
		var g growth
		l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_collections WHERE namespace=$1),(SELECT count(*) FROM iceberg_tables WHERE table_namespace=$1),(SELECT count(*) FROM qualification.file_routes WHERE namespace=$1)`, ns).Scan(&g.Collections, &g.Tables, &g.Routes))
		if g.Collections != n || g.Tables != 2 || g.Routes != 2 {
			t.Fatal("collection infrastructure amplification", g)
		}
		ladder = append(ladder, g)
	}
	report["empty_registry_growth"] = ladder
	l.check("4096_registered_collections_keep_two_tables_and_two_tenant_routes")
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "b", CollectionID: "c-0000"}, {TenantID: "a", CollectionID: "雪'"}}))
	if err = p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "missing", CollectionID: "c"}}); err == nil {
		t.Fatal("unrouted tenant accepted")
	}
	state := map[jsonprofile.RecordKey]CollectionMutation{}
	plans := map[string]CollectionPlan{}
	write := func(op string, ms []CollectionMutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		plan := CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}
		plans[op] = plan
		for _, stage := range []string{"raw", "items"} {
			prep, e := p.PrepareCollection(ctx, plan, stage, 1)
			l.must(e)
			l.commitAndClose(prep)
			_, e = p.RecoverCollection(ctx, plan, stage)
			l.must(e)
		}
		l.must(p.PublishCollection(ctx, plan, 1))
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
		for _, m := range ms {
			if m.Delete {
				delete(state, m.key())
			} else {
				state[m.key()] = m
			}
		}
	}
	seed := []CollectionMutation{
		{Tenant: "a", Collection: "c-0000", ID: "shared", Revision: 1, Body: " {\n \"items\": false, \"owner\": 17, \"account\": [], \"exact\":9007199254740993 } "},
		{Tenant: "a", Collection: "c-0001", ID: "shared", Revision: 1, Body: `[null,{"software":[{"name":"one","version":1},{"name":"two","version":null}]}]`},
		{Tenant: "b", Collection: "c-0000", ID: "shared", Revision: 1, Body: `"other tenant"`},
		{Tenant: "a", Collection: "雪'", ID: "é'", Revision: 1, Body: `true`},
		{Tenant: "a", Collection: "c-0000", ID: "null", Revision: 1, Body: `null`},
		{Tenant: "a", Collection: "c-0000", ID: "unprofileable", Revision: 1, Body: `{"same":1,"same":2}`},
	}
	write("seed", seed)
	old, err := p.PinRoutedCurrent(ctx, ns, "old")
	l.must(err)
	// Qualification bridge only: explicit scope and admitted immutable slice.
	// This is not a durable scheduler or a collection-wide production scan.
	profile := func(pin RoutedPublication, scope jsonprofile.Collection) jsonprofile.Summary {
		slice := routeSlice(scope.TenantID, "")
		_, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "profile-check", slice, map[string]string{"raw": pin.RawLocation, "items": pin.ItemsLocation}}, "raw")
		l.must(e)
		res, e := q.Query(ctx, fmt.Sprintf("SELECT body FROM lake.%s.raw FOR VERSION AS OF %d WHERE tenant=%s AND collection=%s AND slice=%s LIMIT 1025", ns, pin.RawSnapshot, sqlString(scope.TenantID), sqlString(scope.CollectionID), sqlString(slice)))
		l.must(e)
		if len(res.Rows) > 1024 {
			t.Fatal("profile bridge row budget")
		}
		prof, e := jsonprofile.New(jsonprofile.Source{Collection: scope, Slice: slice, Snapshot: fmt.Sprintf("%s@%d", ns, pin.RawSnapshot)}, jsonprofile.DefaultLimits())
		l.must(e)
		bytes := 0
		for _, row := range res.Rows {
			if len(row) != 1 {
				t.Fatal("profile row shape")
			}
			var body string
			l.must(json.Unmarshal(row[0], &body))
			bytes += len(body)
			if bytes > 4<<20 {
				t.Fatal("profile bridge byte budget")
			}
			e = prof.Observe([]byte(body))
			if e != nil && !errors.Is(e, jsonprofile.ErrIncomplete) {
				t.Fatal(e)
			}
		}
		return prof.Summary()
	}
	arrayProfile := profile(old, seed[1].key().Collection)
	if !arrayProfile.Complete || arrayProfile.RecordsProfiled != 1 {
		t.Fatal("collection profile scope")
	}
	found := false
	for _, field := range arrayProfile.Fields {
		if field.Path == `$[]["software"][]["version"]` {
			found = true
			if field.Documents != 1 || field.Occurrences != 2 || field.Types["null"] != 1 || !reflect.DeepEqual(field.ArrayAncestors, []string{"$", `$[]["software"]`}) {
				t.Fatal("nested array profile semantics", field)
			}
		}
		if strings.Contains(field.Path, "owner") {
			t.Fatal("other collection contaminated profile")
		}
	}
	if !found {
		t.Fatal("missing nested array profile")
	}
	incomplete := profile(old, seed[0].key().Collection)
	if incomplete.Complete || incomplete.RecordsSeen != 3 || incomplete.RecordsProfiled != 2 {
		t.Fatal("ambiguous raw JSON must remain stored but unprofiled")
	}
	l.check("collection_scoped_profiles_preserve_nested_arrays_and_explicit_incomplete_evidence")
	oracle := func(pin RoutedPublication, want map[jsonprofile.RecordKey]CollectionMutation) {
		res, e := q.Query(ctx, fmt.Sprintf("SELECT tenant,collection,id,revision,body,route_key,slice FROM lake.%s.raw FOR VERSION AS OF %d", ns, pin.RawSnapshot))
		l.must(e)
		got := map[jsonprofile.RecordKey]CollectionMutation{}
		for _, row := range res.Rows {
			if len(row) != 7 {
				t.Fatal("oracle shape")
			}
			var m CollectionMutation
			var hash, slice string
			l.must(json.Unmarshal(row[0], &m.Tenant))
			l.must(json.Unmarshal(row[1], &m.Collection))
			l.must(json.Unmarshal(row[2], &m.ID))
			l.must(json.Unmarshal(row[3], &m.Revision))
			l.must(json.Unmarshal(row[4], &m.Body))
			l.must(json.Unmarshal(row[5], &hash))
			l.must(json.Unmarshal(row[6], &slice))
			if hash != collectionRouteHash(m.Collection, m.ID) {
				t.Fatal("route hash mismatch")
			}
			prefix := ""
			if pin.RouteVersion > 1 && m.Tenant == "a" {
				prefix = hash[:1]
			}
			if slice != routeSlice(m.Tenant, prefix) {
				t.Fatal("physical address mismatch")
			}
			if _, ok := got[m.key()]; ok {
				t.Fatal("duplicate live key")
			}
			got[m.key()] = m
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("raw oracle mismatch got=%v want=%v", got, want)
		}
		res, e = q.Query(ctx, fmt.Sprintf("SELECT count(*) FROM lake.%s.items FOR VERSION AS OF %d", ns, pin.ItemsSnapshot))
		l.must(e)
		if len(res.Rows) != 1 || string(res.Rows[0][0]) != "0" {
			t.Fatal("unqualified derivative rows")
		}
	}
	oldState := map[jsonprofile.RecordKey]CollectionMutation{}
	for k, v := range state {
		oldState[k] = v
	}
	oracle(old, state)
	for _, m := range seed {
		r, e := p.ReadCollectionRecord(ctx, q, ns, "old", m.key())
		l.must(e)
		if r == nil || r.Body != m.Body || r.PayloadRevision != m.Revision {
			t.Fatal("exact point retrieval")
		}
	}
	l.check("arbitrary_json_and_identical_ids_are_byte_exact_and_scope_isolated")
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	bad := CollectionPlan{Namespace: ns, Operation: "unregistered", Base: base, Mutations: []CollectionMutation{{Tenant: "a", Collection: "absent", ID: "id", Revision: 1, Body: "null"}}}
	if _, e := p.PrepareCollection(ctx, bad, "raw", 1); e == nil {
		t.Fatal("unregistered write accepted")
	}
	var intents int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_intents WHERE namespace=$1 AND operation='unregistered'`, ns).Scan(&intents))
	if intents != 0 {
		t.Fatal("unregistered write created intent")
	}
	wrong := plans["seed"]
	wrong.Mutations = append([]CollectionMutation(nil), seed...)
	wrong.Mutations[0].Collection = "c-0001"
	if _, e := p.RecoverCollection(ctx, wrong, "raw"); e == nil {
		t.Fatal("wrong receipt scope accepted")
	}
	write("replace-delete", []CollectionMutation{{Tenant: "a", Collection: "c-0000", ID: "shared", Revision: 2, Body: `{"replacement_only":true}`}, {Tenant: "a", Collection: "c-0001", ID: "shared", Revision: 2, Delete: true}})
	current, err := p.PinRoutedCurrent(ctx, ns, "current")
	l.must(err)
	oracle(current, state)
	oracle(old, oldState)
	emptyProfile := profile(current, seed[1].key().Collection)
	if !emptyProfile.Complete || emptyProfile.RecordsSeen != 0 || len(emptyProfile.Fields) != 0 {
		t.Fatal("deleted collection evidence persisted")
	}
	if !reflect.DeepEqual(profile(old, seed[1].key().Collection), arrayProfile) {
		t.Fatal("old collection evidence changed")
	}
	r, err := p.ReadCollectionRecord(ctx, q, ns, "current", seed[1].key())
	l.must(err)
	if r != nil {
		t.Fatal("deleted record returned")
	}
	r, err = p.ReadCollectionRecord(ctx, q, ns, "current", seed[2].key())
	l.must(err)
	if r == nil || r.Body != seed[2].Body {
		t.Fatal("cross tenant deletion")
	}
	l.check("full_replacement_delete_and_old_pins_preserve_exact_scope")
	// Stage an old-route writer, then split. The actual catalog fence must refuse it.
	base, err = soakBases(ctx, p, ns)
	l.must(err)
	stale := CollectionPlan{Namespace: ns, Operation: "stale", Base: base, Mutations: []CollectionMutation{{Tenant: "a", Collection: "c-0000", ID: "shared", Revision: 3, Body: "false"}}}
	prepared, err := p.PrepareCollection(ctx, stale, "raw", 1)
	l.must(err)
	defer prepared.DB.Close()
	split := SplitPlan{Namespace: ns, Operation: "split", Tenant: "a", Version: 1, Base: base}
	l.must(p.StageSplit(ctx, q, split, 1))
	l.must(p.AdoptSplit(ctx, split, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, "split", 1)
	l.must(err)
	if _, err = prepared.Tx.Commit(ctx); err == nil {
		t.Fatal("old-route writer committed")
	}
	afterSplit, err := p.PinRoutedCurrent(ctx, ns, "split")
	l.must(err)
	oracle(afterSplit, state)
	oracle(old, oldState)
	for _, m := range seed {
		if _, ok := state[m.key()]; ok {
			r, e := p.ReadCollectionRecord(ctx, q, ns, "split", m.key())
			l.must(e)
			if r == nil || r.Body != state[m.key()].Body {
				t.Fatal("split point retrieval")
			}
		}
	}
	write("after-split", []CollectionMutation{{Tenant: "a", Collection: "c-0001", ID: "shared", Revision: 3, Body: `{"restored":1}`}, {Tenant: "a", Collection: "雪'", ID: "é'", Revision: 2, Delete: true}})
	final, err := p.PinRoutedCurrent(ctx, ns, "final")
	l.must(err)
	oracle(final, state)
	oracle(old, oldState)
	l.check("split_preserves_collection_keys_old_pins_and_fences_old_route_writer")
	for _, reader := range []string{"old", "current", "split", "final"} {
		l.must(p.ReleasePin(ctx, ns, reader))
	}
	if _, e := p.ReadCollectionRecord(ctx, q, ns, "old", seed[0].key()); e == nil {
		t.Fatal("released pin accepted")
	}
}
