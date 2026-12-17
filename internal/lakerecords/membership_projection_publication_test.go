package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

func TestMembershipProjectionTableAndArtifactBounds(t *testing.T) {
	first, err := membershipProjectionTable("default", "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	again, _ := membershipProjectionTable("default", "tenant-a")
	other, _ := membershipProjectionTable("default", "tenant-b")
	if first != again || first == other || !identifier.MatchString(first) {
		t.Fatalf("unstable or colliding tenant table: %q %q %q", first, again, other)
	}
	artifacts := []MembershipProjectionArtifact{
		{Path: "/tmp/a", Rows: 10, FileBytes: 100, SHA256: strings.Repeat("a", 64), RowGroups: 1, Lower: strings.Repeat("0", 64), Upper: strings.Repeat("7", 64)},
		{Path: "/tmp/b", Rows: 5, FileBytes: 80, SHA256: strings.Repeat("b", 64), RowGroups: 1, Lower: strings.Repeat("8", 64), Upper: strings.Repeat("f", 64)},
	}
	if rows, err := validMembershipArtifacts(artifacts); err != nil || rows != 15 {
		t.Fatal(rows, err)
	}
	artifacts[1].Lower = strings.Repeat("6", 64)
	if _, err = validMembershipArtifacts(artifacts); err == nil {
		t.Fatal("overlapping membership artifact ranges were accepted")
	}
	artifacts[1].Lower = artifacts[0].Upper
	if _, err = validMembershipArtifacts(artifacts); err == nil {
		t.Fatal("equal inclusive membership artifact boundaries were accepted")
	}
}

func TestMembershipProjectionCoverageIsDurableAndSourceFenced(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("LAKE_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("membership_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	for index, collection := range []string{"devices", "users"} {
		identity := jsonprofile.Collection{TenantID: "tenant", CollectionID: collection}
		scope := scopeKey(identity)
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, scope, identity.TenantID, identity.CollectionID); err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,
derived_table_name,derived_table_uuid,derived_snapshot,posting_table_name,posting_table_uuid,posting_snapshot,
posting_content_revision,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,1,1,false,'complete',$3,$4,'occurrences_v9',$5,'21','postings_v9',$6,$7,$7,10,10,$8,$9,'key-1')`,
			a.namespace, scope, fmt.Sprintf("00000000-0000-0000-0000-%012d", index+1), fmt.Sprint(index+11),
			fmt.Sprintf("10000000-0000-0000-0000-%012d", index+1), fmt.Sprintf("20000000-0000-0000-0000-%012d", index+1),
			fmt.Sprint(index+31), fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
			t.Fatal(err)
		}
	}
	sources, err := a.MembershipProjectionSources(ctx, "tenant")
	if err != nil || len(sources) != 2 {
		t.Fatal(sources, err)
	}
	proof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil {
		t.Fatal(err)
	}
	projection := fieldvalue.MembershipProjection{
		Tenant: "tenant", Namespace: a.namespace, Generation: "generation-1",
		Projection: fieldvalue.SourceCut{TableUUID: "30000000-0000-0000-0000-000000000001", Snapshot: "41"},
		Sources:    sources, SourceProof: proof, Rows: 12, Objects: 1,
		Layout: fieldvalue.MembershipProjectionVersion, Extraction: fieldvalue.ExtractionVersion,
		Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key-1",
	}
	if err = a.PublishMembershipProjection(ctx, "memberships_v1", projection); err != nil {
		t.Fatal(err)
	}
	loaded, err := a.MembershipProjection(ctx, "tenant")
	if err != nil || loaded.Table != "memberships_v1" || !loaded.Projection.Covers(sources) {
		t.Fatal(loaded, err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_work(namespace,tenant)
VALUES($1,'tenant') ON CONFLICT(namespace,tenant) DO NOTHING`, a.namespace); err != nil {
		t.Fatal(err)
	}
	work, found, err := a.claimMembershipProjectionWork(ctx)
	if err != nil || !found || work.Requested != 1 {
		t.Fatal("projection work was not claimable", work, found, err)
	}
	if err = a.renewMembershipProjectionWork(ctx, work); err != nil {
		t.Fatal("projection work lease did not renew", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.membership_projection_work
SET requested=requested+1 WHERE namespace=$1 AND tenant='tenant'`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if err = a.finishMembershipProjectionWork(ctx, work); err != nil {
		t.Fatal("projection work did not checkpoint captured request", err)
	}
	work, found, err = a.claimMembershipProjectionWork(ctx)
	if err != nil || !found || work.Requested != 2 {
		t.Fatal("concurrent projection request was lost", work, found, err)
	}
	if err = a.finishMembershipProjectionWork(ctx, work); err != nil {
		t.Fatal(err)
	}
	if _, found, err = a.claimMembershipProjectionWork(ctx); err != nil || found {
		t.Fatal("completed projection work remained pending", found, err)
	}
	cut, err := a.CaptureMembershipProjectionCut(ctx, "tenant", func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: projection.Projection.TableUUID, SnapshotID: 99,
			MetadataLocation: "s3://membership-test/table/metadata/00001.metadata.json"}, nil
	})
	if err != nil || cut.Snapshot.SnapshotID != 41 || !cut.Valid() {
		t.Fatal("capture exact membership snapshot", cut, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET posting_snapshot='99',posting_content_revision='99'
WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND tenant='tenant' ORDER BY collection LIMIT 1)`, a.namespace); err != nil {
		t.Fatal(err)
	}
	used := false
	if err = a.UseMembershipProjectionCut(ctx, cut, func(_ context.Context, snapshot TableSnapshot) error {
		used = snapshot.SnapshotID == 41 && snapshot.TableUUID == projection.Projection.TableUUID
		return nil
	}); err != nil || !used {
		t.Fatal("captured projection lost protection after source rollover", err)
	}
	if err = a.ReleaseMembershipProjectionCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if err = a.UseMembershipProjectionCut(ctx, cut, func(context.Context, TableSnapshot) error { return nil }); !errors.Is(err, ErrQueryCut) {
		t.Fatalf("released projection admitted a new read: %v", err)
	}
	if _, err = a.MembershipProjection(ctx, "tenant"); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatalf("stale projection remained visible: %v", err)
	}
	if err = a.PublishMembershipProjection(ctx, "memberships_v1", projection); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale physical generation republished: %v", err)
	}
}
