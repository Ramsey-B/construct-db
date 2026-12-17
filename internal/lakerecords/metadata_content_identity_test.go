package lakerecords

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

// Real PG authority/lease/restart test. It deliberately models two equivalent
// shared-shard commits without asking the untouched tenant to run another job.
func TestMetadataContentRebaseAndRestart(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	tenant := old.Coverage.Tenant
	if err := a.ReleaseFieldValueCut(ctx, old); err != nil {
		t.Fatal(err)
	}
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
 derived_content_revision='21',posting_table_name='postings_test',posting_table_uuid='50000000-0000-0000-0000-000000000001',posting_snapshot='31',posting_content_revision='31'
 WHERE namespace=$1`, a.namespace)
	if err != nil {
		t.Fatal(err)
	}
	ms, err := a.MembershipProjectionSources(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	cs, err := a.CountSummaryProjectionSources(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	mp, _ := fieldvalue.MembershipSourceProof(ms)
	cp, _ := fieldvalue.CountSummarySourceProof(cs)
	m := fieldvalue.MembershipProjection{Tenant: tenant, Namespace: a.namespace, Generation: "m_original", Projection: fieldvalue.SourceCut{TableUUID: "60000000-0000-0000-0000-000000000001", Snapshot: "41"}, Sources: ms, SourceProof: mp, Rows: 7, Objects: 1, Layout: fieldvalue.MembershipProjectionVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"}
	c := fieldvalue.CountSummaryProjection{Tenant: tenant, Namespace: a.namespace, Generation: "c_original", Values: fieldvalue.SourceCut{TableUUID: "70000000-0000-0000-0000-000000000001", Snapshot: "51"}, Fields: fieldvalue.SourceCut{TableUUID: "80000000-0000-0000-0000-000000000001", Snapshot: "61"}, Sources: cs, SourceProof: cp, ValueRows: 7, FieldRows: 1, Layout: fieldvalue.CountSummaryVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"}
	if err = a.PublishMembershipProjection(ctx, "memberships_test", m); err != nil {
		t.Fatal(err)
	}
	if err = a.PublishCountSummaryProjection(ctx, "counts_values", "counts_fields", c); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"membership_projection_work", "count_summary_projection_work"} {
		if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.`+table+`(namespace,tenant,requested,completed) VALUES($1,$2,18,18) ON CONFLICT(namespace,tenant) DO UPDATE SET requested=18,completed=18`, a.namespace, tenant); err != nil {
			t.Fatal(err)
		}
	}
	epoch, err := a.countSourceEpoch(ctx, a.control, tenant, "")
	if err != nil {
		t.Fatal(err)
	}
	load := func(_ context.Context, table string) (TableSnapshot, error) {
		switch table {
		case "memberships_test":
			return TableSnapshot{TableUUID: m.Projection.TableUUID, SnapshotID: 41, MetadataLocation: "s3://fixture/m.metadata.json"}, nil
		case "counts_values":
			return TableSnapshot{TableUUID: c.Values.TableUUID, SnapshotID: 51, MetadataLocation: "s3://fixture/v.metadata.json"}, nil
		case "counts_fields":
			return TableSnapshot{TableUUID: c.Fields.TableUUID, SnapshotID: 61, MetadataLocation: "s3://fixture/f.metadata.json"}, nil
		case old.Table:
			return old.Snapshot, nil
		}
		return TableSnapshot{}, ErrEvidence
	}
	mc, err := a.CaptureMembershipProjectionCut(ctx, tenant, load)
	if err != nil {
		t.Fatal(err)
	}
	cc, err := a.CaptureCountSummaryProjectionCut(ctx, tenant, load)
	if err != nil {
		t.Fatal(err)
	}
	// Paged count admission retains a protected exact input across the rebase.
	cut, err := a.CaptureFieldValueCut(ctx, old.Coverage.Scope, load)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := a.BeginTrinoSummaryAdmission(ctx, tenant, "lake", "fixture", "logical_rebase")
	if err != nil {
		t.Fatal(err)
	}
	for _, physical := range []string{"91", "92"} {
		if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_snapshot=$2,posting_snapshot=$2 WHERE namespace=$1`, a.namespace, physical); err != nil {
			t.Fatal(err)
		}
		got, err := a.countSourceEpoch(ctx, a.control, tenant, "")
		if err != nil || got != epoch {
			t.Fatal("physical rewrite invalidated count epoch", got, epoch, err)
		}
		restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
		if err = restarted.Init(ctx); err != nil {
			t.Fatal(err)
		}
		pm, err := restarted.MembershipProjection(ctx, tenant)
		if err != nil || pm.Projection.Generation != m.Generation {
			t.Fatal("membership lost on rebase/restart", err)
		}
		pc, err := restarted.CountSummaryProjection(ctx, tenant)
		if err != nil || pc.Projection.Generation != c.Generation {
			t.Fatal("count lost on rebase/restart", err)
		}
		current, _ := restarted.MembershipProjectionSources(ctx, tenant)
		if current[0].Postings.Snapshot != physical || pm.Projection.Sources[0].Postings.Snapshot != "31" {
			t.Fatal("physical provenance rewritten")
		}
		for _, table := range []string{"membership_projection_work", "count_summary_projection_work"} {
			var requested, completed int
			if err = a.control.QueryRowContext(ctx, `SELECT requested,completed FROM lake_admission.`+table+` WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&requested, &completed); err != nil || requested != 18 || completed != 18 {
				t.Fatal("rebase scheduled unnecessary rebuild", table, requested, completed, err)
			}
		}
	}
	admission, err = a.AppendTrinoSummaryAdmission(ctx, admission.ID, 0, []FieldValueCut{cut})
	if err != nil || admission.State != "sealed" {
		t.Fatal("physical rebase invalidated protected admission", admission, err)
	}
	entries, err := a.TrinoSummaryAdmissionPage(ctx, admission.ID, 0, 1)
	if err != nil || len(entries) != 1 || entries[0].Source.Occurrences.Snapshot != "21" {
		t.Fatal("admission changed pinned input", entries, err)
	}
	// A same-size replacement still invalidates both, even before population changes.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_content_revision='replacement',posting_content_revision='replacement' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = a.MembershipProjection(ctx, tenant); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("replacement membership accepted", err)
	}
	if _, err = a.CountSummaryProjection(ctx, tenant); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("replacement counts accepted", err)
	}
	if got, e := a.countSourceEpoch(ctx, a.control, tenant, ""); e != nil || got <= epoch {
		t.Fatal("replacement did not advance epoch", got, e)
	}
	// Captured output handles are still exact and protected after replacement/delete.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET coverage_status='incomplete',expected_records=63,indexed_records=63 WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if err = a.UseMembershipProjectionCut(ctx, mc, func(_ context.Context, s TableSnapshot) error {
		if s.SnapshotID != 41 {
			t.Fatal(s)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = a.UseCountSummaryProjectionCut(ctx, cc, func(_ context.Context, v, f TableSnapshot) error {
		if v.SnapshotID != 51 || f.SnapshotID != 61 {
			t.Fatal(v, f)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseMembershipProjectionCut(ctx, mc); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseCountSummaryProjectionCut(ctx, cc); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataContentLegacyMigration(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	tenant := cut.Coverage.Tenant
	before, err := a.countSourceEpoch(ctx, a.control, tenant, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant,requested,completed) VALUES($1,$2,18,18) ON CONFLICT(namespace,tenant) DO UPDATE SET requested=18,completed=18`, a.namespace, tenant); err != nil {
		t.Fatal(err)
	}
	// Use the actual idempotent migration against a pre-upgrade descriptor.
	if _, err = a.control.ExecContext(ctx, metadataContentIdentityDDL); err != nil {
		t.Fatal(err)
	}
	epoch, err := a.countSourceEpoch(ctx, a.control, tenant, "")
	if err != nil || epoch <= before {
		t.Fatal("legacy epoch not fenced", before, epoch, err)
	}
	var requested, completed int
	check := func() {
		t.Helper()
		if err = a.control.QueryRowContext(ctx, `SELECT requested,completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&requested, &completed); err != nil || requested != 19 || completed != 18 {
			t.Fatal("bounded rebuild not queued", requested, completed, err)
		}
	}
	check()
	source, err := a.CountSummaryProjectionSources(ctx, tenant)
	if err != nil || source[0].ContentRevision != "21" {
		t.Fatal(source, err)
	}
	if countSummaryOccurrenceCutMatches(cut, source[0]) {
		t.Fatal("old unproven cut relabelled")
	}
	if _, err = a.control.ExecContext(ctx, metadataContentIdentityDDL); err != nil {
		t.Fatal(err)
	}
	check()
	if got, e := a.countSourceEpoch(ctx, a.control, tenant, ""); e != nil || got != epoch {
		t.Fatal("migration repeated", got, epoch, e)
	}
	if err = a.ReleaseFieldValueCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
}
