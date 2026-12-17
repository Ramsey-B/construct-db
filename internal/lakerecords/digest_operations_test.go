package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestDigestOperationRestart(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	tenant := cut.Coverage.Tenant
	ns := a.namespace
	seedTrinoQueue(t, ctx, a, tenant)
	claim := func() membershipProjectionWork {
		work, ok, e := a.claimCountSummaryProjectionWork(ctx)
		if e != nil || !ok {
			t.Fatal("claim", ok, e)
		}
		return work
	}
	work := claim()
	tables := digestTables(ns, tenant)
	const uuid = "00000000-0000-0000-0000-000000000009"
	base := TableSnapshot{TableUUID: uuid, SnapshotID: 7, MetadataLocation: "s3://b/table/metadata/v4.metadata.json"}
	if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_work(namespace,tenant) VALUES($1,$2) ON CONFLICT DO NOTHING`, ns, tenant); err != nil {
		t.Fatal(err)
	}
	// A lost reply after any of the three table commits leaves the original
	// page in charge. The next owner replays it before constructing new files.
	for i, table := range tables {
		q := bulkRegisterRequest{Table: table, Operation: fmt.Sprintf("ranges-%d", i), Mode: "replace_owned", ExpectedUUID: uuid, ExpectedSnapshot: 7, Files: []BulkRegistrationFile{{Source: "s3://b/table/data/shared.parquet", VersionID: "v1"}}}
		calls := 0
		owned := func(_ context.Context, p bulkRegisterRequest) (int64, error) {
			calls++
			if !reflect.DeepEqual(q, p) {
				t.Fatal("changed registration", p)
			}
			if calls == 1 {
				return 0, context.DeadlineExceeded
			}
			return 8, nil
		}
		restart := func() *CountSummaryProjectionWorker {
			return &CountSummaryProjectionWorker{admission: a, membership: &MembershipProjectionLake{owned: owned}}
		}
		if _, e := restart().registerRangePage(ctx, work, q); !errors.Is(e, context.DeadlineExceeded) {
			t.Fatal(e)
		}
		if err := a.releaseCountSummaryProjectionWork(ctx, work, 0); err != nil {
			t.Fatal(err)
		}
		stale := work
		work = claim()
		if _, e := restart().registerRangePage(ctx, stale, q); !errors.Is(e, ErrConflict) {
			t.Fatal("late publisher", e)
		}
		if e := restart().resumeRangeOperation(ctx, work); e != nil || calls != 2 {
			t.Fatal("replay", calls, e)
		}
		if e := restart().resumeRangeOperation(ctx, work); e != nil || calls != 2 {
			t.Fatal("duplicate replay", calls, e)
		}
	}
	table := tables[2]
	if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.membership_projections(namespace,tenant,generation,table_name,table_uuid,snapshot_id,source_proof,rows,objects,layout,extraction_version,normalization_version,digest_key_id,sources)
 VALUES($1,$2,'g',$3,$4,'7',repeat('a',64),1,1,'x','x','x','k','[]')`, ns, tenant, table, uuid); err != nil {
		t.Fatal(err)
	}
	if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_pins(namespace,tenant,token,table_name,table_uuid,snapshot_id,metadata_location,until_at)
 VALUES($1,$2,'held',$3,$4,'4','old','-infinity')`, ns, tenant, table, uuid); err != nil {
		t.Fatal(err)
	}
	if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_uses(namespace,token,execution) VALUES($1,'held','active')`, ns); err != nil {
		t.Fatal(err)
	}
	ids, locations, err := a.digestPins(ctx, tenant, table, base)
	if err != nil || !ids[4] || !ids[7] || !locations["old"] {
		t.Fatal("lost reader or publication", ids, locations, err)
	}
	job := CleanupJob{PhysicalTable: table, Collection: jsonprofile.Collection{TenantID: ns, CollectionID: table}, RequireObjects: true,
		Selection: RetentionSelection{Base: base, Generation: work.Attempt, ExpireSnapshots: []int64{2}, RetainedSnapshots: []int64{4, 7}, Reachability: manifestGraphProof, RetainedFiles: -1},
		Objects:   &CleanupObjectBinding{Store: strings.Repeat("b", 64)}}
	for i := range 20 {
		path := fmt.Sprintf("s3://b/table/data/%02d.parquet", i)
		job.Selection.CandidateFiles = append(job.Selection.CandidateFiles, path)
		job.Objects.Objects = append(job.Objects.Objects, CleanupObjectVersion{path, "old"})
	}
	job.Selection.Digest = retentionDigest(job.Selection, nil)
	job.Objects.Selection = job.Selection.Digest
	if _, err = a.saveRangeOperation(ctx, work, "expire", job, nil); err != nil {
		t.Fatal(err)
	}
	probe := &reclaimRangeProbe{}
	probe.digest = job.Selection.Digest
	resume := func() error {
		w := CountSummaryProjectionWorker{admission: a, rangeCleanup: probe}
		return w.resumeRangeOperation(ctx, work)
	}
	if !errors.Is(resume(), context.DeadlineExceeded) || len(probe.calls) > 0 {
		t.Fatal("deleted before verification")
	}
	if !errors.Is(resume(), context.DeadlineExceeded) {
		t.Fatal("missing failed delete")
	}
	if err = resume(); err != nil || !reflect.DeepEqual(probe.calls, [][2]int{{0, 16}, {0, 16}, {16, 4}}) {
		t.Fatal(err, probe.calls)
	}
}

func TestDigestStatsReturn(t *testing.T) {
	head := TableSnapshot{registrationLocation: "s3://b/t", TableUUID: "test"}
	makeManifest := func(content, version string) digestManifest {
		hash := hashString(content)
		f := BulkRegistrationFile{Digest: hash, Source: "s3://b/t/digest-stats/" + hashString("c") + "/stats/" + hash + ".parquet", VersionID: version}
		v := digestManifest{Collections: map[string]digestCollection{"c": {Stats: f}}}
		v.Cuts[1].TableUUID = head.TableUUID
		return v
	}
	first, second, again := makeManifest("a", "v1"), makeManifest("b", "v2"), makeManifest("a", "v3")
	if r := obsoleteRangeStats(head, first, again); len(r.Files) > 0 {
		t.Fatal("current key", r)
	}
	r := obsoleteRangeStats(head, first, second)
	if len(r.Files) != 1 || r.Files[0].VersionID != "v1" || r.Files[0].Path != again.Collections["c"].Stats.Source {
		t.Fatal("unfenced key reuse", r)
	}
	if r := obsoleteRangeStats(head, second, again); len(r.Files) != 1 || r.Files[0].VersionID != "v2" {
		t.Fatal(r)
	}
}
