package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestPagedProfileManifest(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "s", Reader: "run", Prefix: "", Generation: 1, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 2}, RouteVersion: 3}}
	s := &SliceProfile{Version: "slice-profile-paged-v1", Slice: "s", Generation: 1, RawSnapshot: 2, RouteVersion: 3, Complete: true, CollectionPages: "run", CollectionCount: 80}
	s.mergeState = []byte(catalogHash("slice-profile-paged-v1", a.Namespace, a.Tenant, a.Prefix, s.CollectionPages, "1", "2", "3", "80", "true"))
	if e := validatePagedProfile(a, s); e != nil {
		t.Fatal(e)
	}
	if _, e := decodeSliceEvidence(s, s.mergeState); e == nil {
		t.Fatal("paged summary silently treated as empty")
	}
	s.CollectionCount++
	if validatePagedProfile(a, s) == nil {
		t.Fatal("modified count accepted")
	}
	for _, raw := range []string{`{"version":"profile-unit-collections-v1","unit_key":"k","collections":-1}`, `{"version":"profile-unit-collections-v1","unit_key":"foreign","collections":2}`, `{"version":"profile-unit-collections-v1","unit_key":"k","collections":65537}`} {
		if _, e := decodePagedUnit("k", []byte(raw)); e == nil {
			t.Fatal("invalid unit manifest")
		}
	}
}

func TestComposeProfileCollectionPages(t *testing.T) {
	if os.Getenv("FILEPLANE_PROFILE_COLLECTION_PAGES") != "1" {
		t.Skip("explicit paged profile qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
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
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	_, e = p.CreateCollectionDomain(ctx, ns, []string{"load"}, 0)
	l.must(e)
	l.must(p.EnableLifecycle(ctx, ns))
	var scopes []jsonprofile.Collection
	var ms []CollectionMutation
	for i := 0; i < 80; i++ {
		col := fmt.Sprintf("c%03d", i)
		scopes = append(scopes, jsonprofile.Collection{TenantID: "load", CollectionID: col})
		ms = append(ms, CollectionMutation{Tenant: "load", Collection: col, ID: "r", Revision: 1, Body: `{"original":"yes"}`})
	}
	l.must(p.RegisterCollections(ctx, ns, scopes))
	l.must(loadWrite(ctx, p, ns, "seed", ms))
	slice := routeSlice("load", "")
	report := map[string]any{"profile": "profile-collection-pages-v1", "namespace": ns, "collections": 80, "scale_qualified": false, "model_calls": 0}
	defer func() {
		report["passed"] = !t.Failed()
		report["checks"] = l.checks
		t.Logf("PAGED_PROFILE_EVIDENCE %s", mustJSON(report))
	}()
	crash := func(phase string) {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProfileCrashChild$", "-test.v")
		cmd.Env = append(os.Environ(), "FILEPLANE_PROFILE_CRASH="+phase)
		b, _ := json.Marshal(ns)
		cmd.Stdin = strings.NewReader(string(b))
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 86 {
			t.Fatalf("crash %s: %v %s", phase, err, out)
		}
	}
	crash("unitpage")
	var staged, units int
	l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_unit_collections WHERE namespace=$1),(SELECT count(*) FROM qualification.file_profile_units WHERE namespace=$1)`, ns).Scan(&staged, &units))
	if staged != 0 || units != 0 {
		t.Fatal("partial unit survived crash", staged, units)
	}
	l.check("process_death_before_unit_eof_rolls_back_all_staged_contributions")
	crash("collection")
	var count int64
	var done bool
	l.must(p.DB.QueryRowContext(ctx, `SELECT collection_count,collection_done FROM qualification.file_profile_attempts WHERE namespace=$1`, ns).Scan(&count, &done))
	if count != 32 || done {
		t.Fatal("first checkpoint not one bounded page", count, done)
	}
	status, _, _, e := p.ReadSliceProfile(ctx, ns, slice)
	l.must(e)
	if status != "pending" {
		t.Fatal("partial collection pages published")
	}
	l.check("process_death_after_32_collection_checkpoint_keeps_slice_pending")
	oldOwner, e := p.profileClaim(ctx, ns)
	l.must(e)
	_, e = p.profileClaim(ctx, ns)
	l.must(e)
	if e = p.profileFinish(ctx, oldOwner, nil, "stale owner"); e == nil {
		t.Fatal("old owner released a newer attempt")
	}
	l.check("rotated_owner_token_rejects_stale_completion")
	finish := func(h profileHooks) *SliceProfile {
		for i := 0; i < 60; i++ {
			worked, err := p.profileStepMode(ctx, q, ns, h, true)
			l.must(err)
			status, s, reason, err := p.ReadSliceProfile(ctx, ns, slice)
			l.must(err)
			if status == "ready" {
				return s
			}
			if status == "refused" {
				t.Fatal("profile refused", reason)
			}
			if !worked {
				t.Fatal("pending profile stalled")
			}
		}
		t.Fatal("profile step budget")
		return nil
	}
	s := finish(profileHooks{})
	if s.CollectionCount != 80 || !s.Complete || s.CollectionPages == "" {
		t.Fatal("resume lost coverage", s)
	}
	var spans int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_collection_spans WHERE namespace=$1 AND run_id=$2`, ns, s.CollectionPages).Scan(&spans))
	if spans != 3 {
		t.Fatal("duplicate or missing span", spans)
	}
	l.check("restart_resumes_collection_cursor_without_duplicate_counts")
	read := func(col string) *jsonprofile.Evidence {
		tx, e := p.DB.BeginTx(ctx, nil)
		l.must(e)
		defer tx.Rollback()
		var public, private []byte
		l.must(tx.QueryRowContext(ctx, `SELECT summary,merge_state FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, slice).Scan(&public, &private))
		var summary SliceProfile
		l.must(json.Unmarshal(public, &summary))
		ev, e := readPagedCollection(ctx, tx, ns, "load", "", col, &summary, private)
		l.must(e)
		return ev
	}
	if read("c010").Summary().RecordsProfiled != 1 || read("missing").Summary().RecordsProfiled != 0 {
		t.Fatal("presence/absence proof")
	}
	// A missing contribution or span must not be converted into proven absence.
	for _, span := range []bool{false, true} {
		tx, e := p.DB.BeginTx(ctx, nil)
		l.must(e)
		var public, private []byte
		l.must(tx.QueryRowContext(ctx, `SELECT summary,merge_state FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, slice).Scan(&public, &private))
		var summary SliceProfile
		l.must(json.Unmarshal(public, &summary))
		ck := catalogHash("load", "c010")
		if span {
			_, e = tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_collection_spans WHERE namespace=$1 AND slice=$2 AND run_id=$3 AND after_key=(SELECT after_key FROM qualification.file_profile_collection_spans WHERE namespace=$1 AND slice=$2 AND run_id=$3 AND after_key<$4 ORDER BY after_key DESC LIMIT 1)`, ns, slice, summary.CollectionPages, ck)
		} else {
			_, e = tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_collection_pages WHERE namespace=$1 AND slice=$2 AND run_id=$3 AND collection_key=$4`, ns, slice, summary.CollectionPages, ck)
		}
		l.must(e)
		if _, e = readPagedCollection(ctx, tx, ns, "load", "", "c010", &summary, private); !errors.Is(e, jsonprofile.ErrEvidence) {
			t.Fatal("missing evidence interpreted as empty", span, e)
		}
		l.must(tx.Rollback())
	}
	l.check("missing_collection_or_page_proof_fails_closed_not_empty")
	// A missing unit contribution cannot silently lower the completed slice's
	// collection count: EOF must match every unit marker's contribution count.
	var unit string
	var contribution []byte
	l.must(p.DB.QueryRowContext(ctx, `SELECT unit_key,evidence FROM qualification.file_profile_unit_collections WHERE namespace=$1 AND collection_key=$2`, ns, catalogHash("load", "c010")).Scan(&unit, &contribution))
	tx, e := p.DB.BeginTx(ctx, nil)
	l.must(e)
	l.must(enqueueProfileSlices(ctx, tx, ns, []string{"load"}, []string{slice}))
	_, e = tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_unit_collections WHERE namespace=$1 AND slice=$2 AND unit_key=$3 AND collection_key=$4`, ns, slice, unit, catalogHash("load", "c010"))
	l.must(e)
	l.must(tx.Commit())
	refused := false
	for i := 0; i < 30; i++ {
		_, e = p.profileStepMode(ctx, q, ns, profileHooks{}, true)
		l.must(e)
		status, _, reason, err := p.ReadSliceProfile(ctx, ns, slice)
		l.must(err)
		if status == "ready" {
			t.Fatal("missing unit contribution published")
		}
		if status == "refused" {
			if reason != "invalid paged collection evidence" {
				t.Fatal(reason)
			}
			refused = true
			break
		}
	}
	if !refused {
		t.Fatal("missing contribution did not reach refusal")
	}
	_, e = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_profile_unit_collections VALUES($1,$2,$3,$4,'c010',$5)`, ns, slice, unit, catalogHash("load", "c010"), contribution)
	l.must(e)
	// Simulate an old fan-out refusal: ordinary native polling must retry it
	// without requiring a data rewrite or a manually triggered rebuild.
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET reason='profile collection fanout budget' WHERE namespace=$1 AND slice=$2`, ns, slice)
	l.must(e)
	s = finish(profileHooks{})
	if s.CollectionCount != 80 {
		t.Fatal("automatic refusal recovery lost collections")
	}
	l.check("missing_unit_contribution_refuses_and_legacy_fanout_refusal_retries_automatically")
	// Rebuild the same generation source, then mutate after its first page.
	tx, e = p.DB.BeginTx(ctx, nil)
	l.must(e)
	l.must(enqueueProfileSlices(ctx, tx, ns, []string{"load"}, []string{slice}))
	l.must(tx.Commit())
	changed := false
	oldRun := ""
	s = finish(profileHooks{CollectionPageCommitted: func(a *profileAttempt) {
		if changed {
			return
		}
		changed = true
		oldRun = a.Reader
		l.must(loadWrite(ctx, p, ns, "change-mid-pages", []CollectionMutation{{Tenant: "load", Collection: "c000", ID: "r", Revision: 2, Body: `{"replacement":"new"}`}, {Tenant: "load", Collection: "c001", ID: "r", Revision: 2, Delete: true}, {Tenant: "load", Collection: "c002", ID: "r2", Revision: 1, Body: `{"original":"second","items":[{"code":"a"},{"code":"b"}]}`}}))
	}})
	if !changed || s.CollectionPages == oldRun || s.CollectionCount != 79 || read("c001").Summary().RecordsSeen != 0 || read("c002").Summary().RecordsSeen != 2 {
		t.Fatal("mixed replacement/delete generations", s)
	}
	for _, field := range read("c000").Summary().Fields {
		if strings.Contains(field.Path, "original") {
			t.Fatal("old field survived replacement")
		}
	}
	arrayField := false
	for _, field := range read("c002").Summary().Fields {
		if field.Path == `$["items"][]["code"]` {
			arrayField = len(field.ArrayAncestors) == 1 && field.Documents == 1 && field.DistinctEstimate == 2
		}
	}
	if !arrayField {
		t.Fatal("multi-unit collection merge lost array ancestry or cardinality")
	}
	l.check("multi_unit_collection_merge_preserves_new_array_ancestry_counts_and_cardinality")
	var stale, pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_collection_pages WHERE namespace=$1 AND run_id<>$2),(SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1)`, ns, s.CollectionPages).Scan(&stale, &pins))
	if stale != 0 || pins != 0 {
		t.Fatal("retained stale generation or pin", stale, pins)
	}
	l.check("replacement_delete_during_checkpoint_fences_old_generation_and_cleans_old_pages")
	for i := 0; i < 200; i++ {
		worked, e := p.catalogStep(ctx, ns, nil)
		l.must(e)
		if !worked {
			break
		}
	}
	var ready int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND prefix='' AND status='ready' AND published_ready`, ns).Scan(&ready))
	if ready != 80 {
		t.Fatal("collection catalog did not consume paged evidence", ready)
	}
	l.check("catalog_publishes_all_collections_including_proven_empty_deleted_collection")
}
