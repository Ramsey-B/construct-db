package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

func membershipTestFragment(namespace, collection, revision string) membershipFragment {
	return membershipFragment{Source: fieldvalue.MembershipSource{
		Coverage: fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: "tenant", Namespace: namespace, Collection: collection}, Source: fieldvalue.SourceCut{TableUUID: "source-" + collection, Snapshot: revision}, Status: "complete", ExpectedRecords: 10, IndexedRecords: 10, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key-1"},
		Postings: fieldvalue.SourceCut{TableUUID: "posting", Snapshot: "21"}, ContentRevision: revision},
		Files: []BulkRegistrationFile{{Source: "s3://test/membership/" + collection + revision + ".parquet", Digest: strings.Repeat("a", 64), Rows: 7, Bytes: 100, ETag: "etag"}}}
}

func TestMembershipIncrementalPreservesUnchangedFilesAndDeletesOldContribution(t *testing.T) {
	a, b := membershipTestFragment("default", "a", "1"), membershipTestFragment("default", "b", "1")
	base := membershipBuildState{Table: "members", UUID: "00000000-0000-0000-0000-000000000001", Snapshot: 51, Fragments: []membershipFragment{a, b}}
	changed := membershipTestFragment("default", "a", "2")
	// Deleting some records can reduce membership; shared values remain in the
	// exact per-collection builder output rather than being subtracted by row ID.
	changed.Files[0].Rows = 3
	// A physical posting compaction is not a logical source change.
	rebased := b.Source
	rebased.Postings.Snapshot = "22"
	p, err := membershipPending(base, base.Table, TableSnapshot{TableUUID: base.UUID, SnapshotID: 51}, []fieldvalue.MembershipSource{changed.Source, rebased}, map[string]membershipFragment{"a": changed})
	if err != nil {
		t.Fatal(err)
	}
	if p.Request.Bootstrap || !reflect.DeepEqual(p.Request.Removed, []string{a.Files[0].Source}) || !reflect.DeepEqual(p.Request.Files, changed.Files) {
		t.Fatalf("rewrote unrelated data: %+v", p.Request)
	}
	if !reflect.DeepEqual(p.State.Fragments[1].Files, b.Files) {
		t.Fatal("unchanged bucket receipts changed")
	}
	p.State.Snapshot = 52
	projection, err := p.State.projection("default", "tenant")
	if err != nil || projection.Rows != 10 || projection.Objects != 2 {
		t.Fatal(projection, err)
	}
	if _, err = membershipPending(base, base.Table, TableSnapshot{TableUUID: base.UUID, SnapshotID: 52}, projection.Sources, map[string]membershipFragment{"a": changed}); !errors.Is(err, ErrConflict) {
		t.Fatal("stale base accepted", err)
	}
	if _, err = membershipPending(base, base.Table, TableSnapshot{TableUUID: base.UUID, SnapshotID: 51}, projection.Sources, nil); err == nil {
		t.Fatal("missing changed collection accepted")
	}
}

func TestMembershipPendingRecoversLostCommitReplyWithoutSourceOrLocalFiles(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", os.Getenv("LAKE_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("member_recovery_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_work(namespace,tenant) VALUES($1,'tenant')`, a.namespace); err != nil {
		t.Fatal(err)
	}
	work, found, err := a.claimMembershipProjectionWork(ctx)
	if err != nil || !found {
		t.Fatal(work, err)
	}
	f := membershipTestFragment(a.namespace, "docs", "1")
	p, err := membershipPending(membershipBuildState{}, "members", TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7}, []fieldvalue.MembershipSource{f.Source}, map[string]membershipFragment{"docs": f})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.saveMembershipPending(ctx, work, membershipBuildState{}, p); err != nil {
		t.Fatal(err)
	}
	commits := 0
	lost := true
	registration := func(_ context.Context, q bulkRegisterRequest) (int64, error) {
		if !reflect.DeepEqual(q, p.Request) {
			t.Fatal("recovery changed frozen native request")
		}
		if commits == 0 {
			commits++
		}
		if lost {
			lost = false
			return 0, errors.New("simulated lost successful native reply")
		}
		return 8, nil
	}
	l := &MembershipProjectionLake{admission: a, owned: registration}
	if _, err = l.resolveMembershipPending(ctx, work, &p); err == nil {
		t.Fatal("lost reply treated as acknowledged")
	}
	state, pending, err := a.membershipBuild(ctx, "tenant")
	if err != nil || pending == nil || state.Snapshot != 0 {
		t.Fatal(state, pending, err)
	}
	if err = a.releaseMembershipProjectionWork(ctx, work, 0); err != nil {
		t.Fatal(err)
	}
	newWork, found, err := a.claimMembershipProjectionWork(ctx)
	if err != nil || !found {
		t.Fatal(err)
	}
	// The old lease cannot acknowledge even a genuine committed snapshot.
	if _, err = l.resolveMembershipPending(ctx, work, pending); !errors.Is(err, ErrConflict) {
		t.Fatal("stale lease acknowledged", err)
	}
	state, err = l.resolveMembershipPending(ctx, newWork, pending)
	if err != nil || state.Snapshot != 8 || commits != 1 {
		t.Fatal(state, commits, err)
	}
	state, pending, err = a.membershipBuild(ctx, "tenant")
	if err != nil || pending != nil || state.Snapshot != 8 {
		t.Fatal(state, pending, err)
	}
	// Working state is not navigation authority. Current source checks still own
	// publication; no rows were seeded into collections/coverage by this test.
	var count int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.membership_projections WHERE namespace=$1`, a.namespace).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

func TestMembershipFragmentOwnershipRejectsMixedScopes(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := t.TempDir() + "/member.parquet"
	_, err = db.Exec(`COPY (SELECT 'tenant' tenant,'default' namespace,'docs' collection,'key-1' digest_key_id) TO '` + path + `' (FORMAT PARQUET)`)
	if err != nil {
		t.Fatal(err)
	}
	source := membershipTestFragment("default", "docs", "1").Source
	if err = verifyMembershipFragmentScope(path, source); err != nil {
		t.Fatal(err)
	}
	source.Coverage.Collection = "other"
	if err = verifyMembershipFragmentScope(path, source); err == nil {
		t.Fatal("cross-collection artifact assigned ownership")
	}
}
