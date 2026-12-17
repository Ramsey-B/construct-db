package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

func TestQueryFieldEnrollmentExpansion(t *testing.T) {
	prior := fieldvalue.SourceCut{TableUUID: "source", Snapshot: "1"}
	catalog := func(ids ...string) *fieldvalue.Catalog {
		c := &fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{}}
		for _, id := range ids {
			c.Fields[id] = fieldvalue.FieldSpec{ID: id}
		}
		return c
	}
	empty, _ := publishedQueryFields(catalog(), true, nil, fieldvalue.SourceCut{}, prior)
	covered, _ := publishedQueryFields(catalog("a", "b"), true, nil, fieldvalue.SourceCut{}, prior)
	all, _ := publishedQueryFields(nil, true, nil, fieldvalue.SourceCut{}, prior)
	for _, tc := range []struct {
		name     string
		selected *fieldvalue.Catalog
		old      []byte
		source   fieldvalue.SourceCut
		want     bool
	}{
		{"empty-then-first-fields", catalog("a"), empty, prior, true},
		{"new-eligible-field", catalog("a", "c"), covered, prior, true},
		{"same-fields", catalog("b", "a"), covered, prior, false},
		{"fewer-fields", catalog("a"), covered, prior, false},
		{"no-eligible-fields", catalog(), covered, prior, false},
		{"all-to-selected", catalog("c"), all, prior, false},
		{"selected-to-all", nil, covered, prior, true},
		{"unknown-legacy", catalog("a"), nil, prior, true},
		{"stale-source", catalog("a"), covered, fieldvalue.SourceCut{TableUUID: "source", Snapshot: "2"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := queryFieldsNeedBackfill(tc.selected, tc.old, tc.source)
			if err != nil || got != tc.want {
				t.Fatal(got, err)
			}
		})
	}
	if _, err := queryFieldsNeedBackfill(catalog("a"), []byte("broken"), prior); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
}

func TestQueryFieldEnrollmentRebuildFence(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	c := fieldValueScope(cut.Coverage.Scope)
	scope := scopeKey(c)
	prior := cut.Coverage.Source
	empty, err := publishedQueryFields(&fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{}}, true, nil, fieldvalue.SourceCut{}, prior)
	must(err)
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=2,completed=1,backfill_required=false,query_field_coverage=$3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope, empty)
	must(err)
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_changes(namespace,scope,record_hash,record_id,record_revision,deleted,generation) VALUES($1,$2,$3,'new',1,false,2)`, a.namespace, scope, hashString("new"))
	must(err)
	_, err = a.adoptFieldValueWork(ctx, "", 16)
	must(err)
	work, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || work.Backfill {
		t.Fatal("expected incremental work", work)
	}
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://enrollment-test/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	must(err)
	defer reader.Close()
	job, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
	must(err)
	w := &FieldValueWorker{admission: a}
	selected := &fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{"any_path": {ID: "new-field"}}}
	// A newer write coalesces while this attempt owns its immutable source.
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_changes SET record_revision=2,generation=3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	restarted, err := w.ensureQueryFieldCoverage(ctx, work, job, selected)
	must(err)
	if !restarted {
		t.Fatal("new field was left permanently unqualified")
	}
	var retained, pending bool
	must(a.control.QueryRowContext(ctx, `SELECT query_field_coverage=$3 AND coverage_status='complete' AND completed=1,
requested=3 AND backfill_required AND job IS NULL AND lease_until<=clock_timestamp()
FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope, empty).Scan(&retained, &pending))
	if !retained || !pending {
		t.Fatal("lost published cut or queued rebuild", retained, pending)
	}
	next, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || !next.Backfill || next.Generation != 3 {
		t.Fatal("rebuild was not claimable", next)
	}
	if _, err = w.ensureQueryFieldCoverage(ctx, work, job, selected); !errors.Is(err, ErrConflict) {
		t.Fatal("stale attempt changed newer work", err)
	}
	if restart, err := w.ensureQueryFieldCoverage(ctx, next, fieldValueJob{}, selected); err != nil || restart {
		t.Fatal("backfill restart loop", restart, err)
	}
}

func TestFieldExpansionFreezesFieldsAndRetainsNewerChanges(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	c := fieldValueScope(cut.Coverage.Scope)
	scope := scopeKey(c)
	prior := cut.Coverage.Source
	old := &fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{"old": {ID: "owner"}}}
	both := &fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{"old": {ID: "owner"}, "new": {ID: "value"}}}
	coverage, err := publishedQueryFields(old, true, nil, fieldvalue.SourceCut{}, prior)
	must(err)
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=2,completed=1,backfill_required=false,query_field_coverage=$3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope, coverage)
	must(err)
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_changes(namespace,scope,record_hash,record_id,record_revision,deleted,generation) VALUES($1,$2,$3,'r',1,false,2)`, a.namespace, scope, hashString("r"))
	must(err)
	_, err = a.adoptFieldValueWork(ctx, "", 16)
	must(err)
	work, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found {
		t.Fatal("no incremental claim")
	}
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: prior.TableUUID, SnapshotID: 17, MetadataLocation: "s3://enrollment-test/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	must(err)
	defer reader.Close()
	job, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
	must(err)
	w := &FieldValueWorker{admission: a, writer: &FieldValueLake{}, extractor: fieldvalue.Extractor{DigestKeyID: cut.Coverage.DigestKeyID}}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET active_batch=1 WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	if _, err = w.ensureQueryFieldCoverage(ctx, work, job, both); !errors.Is(err, ErrBackpressure) {
		t.Fatal("expansion accepted an unacknowledged native commit", err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET active_batch=NULL WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	checkpointed, err := w.ensureQueryFieldCoverage(ctx, work, job, both)
	must(err)
	if !checkpointed {
		t.Fatal("field expansion was not checkpointed")
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	next, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || next.Backfill || next.Generation != 2 {
		t.Fatal("newer write displaced frozen expansion", next)
	}
	resumed, _, err := a.openFieldValueJob(ctx, reader, next, "occurrences_task_test")
	must(err)
	if resumed.Pin != job.Pin || resumed.source() != job.source() || resumed.Snapshot.MetadataLocation != job.Snapshot.MetadataLocation ||
		!slices.Equal(resumed.AddedFields, []string{"value"}) {
		t.Fatal("resumed wrong expansion")
	}
	if restarted, err := w.ensureQueryFieldCoverage(ctx, next, resumed, both); err != nil || restarted {
		t.Fatal("newer write restarted the existing expansion", err)
	}
	delta := fieldValueDeltaCatalog(both, resumed.AddedFields)
	if len(delta.Fields) != 1 || delta.Fields["old"].ID != "owner" {
		t.Fatal("wrong delta field selection", delta.Fields)
	}
}

func TestPublishedQueryFieldCoverage(t *testing.T) {
	cut := fieldvalue.SourceCut{TableUUID: "table", Snapshot: "1"}
	nextCut := fieldvalue.SourceCut{TableUUID: "table", Snapshot: "2"}
	catalog := func(ids ...string) *fieldvalue.Catalog {
		c := &fieldvalue.Catalog{Fields: map[string]fieldvalue.FieldSpec{}}
		for _, id := range ids {
			c.Fields[id] = fieldvalue.FieldSpec{ID: id}
		}
		return c
	}
	old, err := publishedQueryFields(catalog("a", "b"), true, nil, fieldvalue.SourceCut{}, cut)
	if err != nil {
		t.Fatal(err)
	}
	all, err := publishedQueryFields(nil, true, nil, fieldvalue.SourceCut{}, cut)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		selected *fieldvalue.Catalog
		backfill bool
		previous []byte
		prior    fieldvalue.SourceCut
		wantAll  bool
		fields   []string
	}{
		{"full-selected", catalog("b", "c"), true, old, cut, false, []string{"b", "c"}},
		{"incremental-intersection", catalog("b", "c"), false, old, cut, false, []string{"b"}},
		{"legacy", catalog("b", "c"), false, nil, cut, false, nil},
		{"old-publisher-advanced-source", catalog("a", "b"), false, old, nextCut, false, nil},
		{"full-dynamic", nil, true, nil, cut, true, nil},
		{"incremental-dynamic", nil, false, all, cut, true, nil},
		{"selected-to-dynamic", nil, false, old, cut, false, []string{"a", "b"}},
		{"dynamic-to-selected", catalog("b", "c"), false, all, cut, false, []string{"b", "c"}},
		{"legacy-to-dynamic", nil, false, nil, cut, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := publishedQueryFields(tc.selected, tc.backfill, tc.previous, tc.prior, nextCut)
			var got queryFieldCoverage
			if err != nil || json.Unmarshal(wire, &got) != nil {
				t.Fatal(err, string(wire))
			}
			if got.Source != nextCut || got.Version != queryFieldCoverageVersion || got.All != tc.wantAll || len(got.Fields) != len(tc.fields) {
				t.Fatal(got)
			}
			for _, id := range tc.fields {
				if !got.Fields[id] {
					t.Fatal(got)
				}
			}
		})
	}
}

// A change to the number of distinct integers must never by itself turn
// an incremental replacement into a collection-wide expansion.
func TestIntegerEvidenceAcrossDiscoveryFloor(t *testing.T) {
	collection := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	current := fieldValueJob{IncludeSmallIntegers: true}
	var legacy fieldValueJob
	if err := json.Unmarshal([]byte(`{"generation":1}`), &legacy); err != nil {
		t.Fatal(err)
	}
	build := func(job fieldValueJob, n int) *fieldvalue.Catalog {
		t.Helper()
		p, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "live", Snapshot: fmt.Sprint(n)}, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 32; i++ {
			if err := p.Observe([]byte(fmt.Sprintf(`{"reading":%d,"flags":[{"x":%d}],"valid":true,"fraction":0.125}`, i%n, i%n))); err != nil {
				t.Fatal(err)
			}
		}
		sigs := p.DiscoverySignatures()
		if len(sigs) != 2 {
			t.Fatal(sigs)
		}
		for _, s := range sigs {
			if s.GlobalEligible() != (n >= jsonprofile.DiscoveryMinimum) {
				t.Fatal("nomination changed", s)
			}
		}
		c, err := fieldvalue.CatalogFromDiscovery("ns", p.Summary(), job.enrollmentSignatures(sigs))
		if err != nil {
			t.Fatal(err)
		}
		return &c
	}
	prior := fieldvalue.SourceCut{TableUUID: "source", Snapshot: "1"}
	before := build(current, 1)
	after := build(current, jsonprofile.DiscoveryMinimum)
	if len(before.Fields) != 2 || len(after.Fields) != 2 {
		t.Fatal(before.Fields, after.Fields)
	}
	for _, tc := range []struct {
		base, target *fieldvalue.Catalog
		expand       bool
	}{
		{before, after, false}, {after, before, false}, {build(legacy, 1), before, true},
	} {
		coverage, err := publishedQueryFields(tc.base, true, nil, fieldvalue.SourceCut{}, prior)
		if err != nil {
			t.Fatal(err)
		}
		needs, err := queryFieldsNeedBackfill(tc.target, coverage, prior)
		if err != nil || needs != tc.expand {
			t.Fatalf("backfill=%v want=%v err=%v", needs, tc.expand, err)
		}
		if tc.expand && len(addedQueryFields(tc.target, coverage, prior)) != 2 {
			t.Fatal("legacy coverage silently promoted")
		}
	}
}
