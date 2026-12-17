package lakerecords

import (
	"context"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestMixedMergeIdentityCommit(t *testing.T) {
	base := mutationIdentityBase{UUID: "uuid", Snapshot: 30, Proven: true, Metadata: "s3://bucket/base.metadata.json", LastSequence: 7}
	good := TableSnapshot{TableUUID: "uuid", MetadataLocation: "s3://bucket/after.metadata.json", SnapshotID: 12, parentKnown: true, parentSnapshotID: 22,
		parentParentKnown: true, parentParentSnapshotID: 30, previousMetadataLocation: base.Metadata, parentSequence: 8, snapshotSequence: 9, lastSequence: 9}
	if !mutationIdentitySuccessor(base, good) {
		t.Fatal("atomic mixed MERGE rejected")
	}
	for _, kind := range []string{"intervening-commit", "old-parent", "sequence-gap", "wrong-base", "missing-parent", "unknown-history", "future-sequence", "same-metadata"} {
		bad := good
		switch kind {
		case "intervening-commit":
			bad.previousMetadataLocation = "other"
		case "old-parent":
			bad.parentSequence = 7
		case "sequence-gap":
			bad.snapshotSequence = 10
		case "wrong-base":
			bad.parentParentSnapshotID = 29
		case "missing-parent":
			bad.parentParentKnown = false
		case "unknown-history":
			bad.previousMetadataLocation = ""
		case "future-sequence":
			bad.lastSequence = 10
		case "same-metadata":
			bad.MetadataLocation = base.Metadata
		}
		if mutationIdentitySuccessor(base, bad) {
			t.Fatal("unqualified mixed MERGE accepted", kind)
		}
	}
}

func TestBulkIdentityPrefix(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("bulk-identity-%d", time.Now().UnixNano())}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c');`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	digest := hashString("plan")
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.bulk_imports(namespace,scope,tenant,collection,import_id,manifest_digest,state,rows,raw_bytes,segments) VALUES($1,$2,'t','c','i',$3,'publishing',4,0,2)`, a.namespace, scope, digest); err != nil {
		t.Fatal(err)
	}
	first := TableSnapshot{TableUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", MetadataLocation: "s3://bucket/t/metadata/a.metadata.json", SnapshotID: 30, parentKnown: true}
	second := first
	second.SnapshotID = 12
	second.parentSnapshotID = 30
	checkpoint := func(before int64, s *TableSnapshot, rollback bool) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err = a.checkpointBulkIdentity(ctx, tx, scope, "i", digest, before, 2, s); err != nil {
			t.Fatal(err)
		}
		if !rollback {
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(wantRows, wantSnapshot int64) {
		t.Helper()
		var rows, snap int64
		if err := db.QueryRowContext(ctx, `SELECT identity_rows,identity_snapshot FROM lake_admission.bulk_imports WHERE namespace=$1`, a.namespace).Scan(&rows, &snap); err != nil || rows != wantRows || snap != wantSnapshot {
			t.Fatal(rows, snap, err)
		}
	}
	checkpoint(0, &first, false)
	check(2, 30)
	checkpoint(2, &second, true)
	check(2, 30)
	checkpoint(2, &second, false)
	check(4, 12)
	for _, kind := range []string{"wrong-parent", "unknown-parent", "wrong-uuid", "wrong-prefix-count", "nonnative"} {
		checkpoint(0, &first, false)
		bad := second
		before := int64(2)
		pointer := &bad
		switch kind {
		case "wrong-parent":
			bad.parentSnapshotID = 90
		case "unknown-parent":
			bad.parentKnown = false
		case "wrong-uuid":
			bad.TableUUID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
		case "wrong-prefix-count":
			before = 3
		case "nonnative":
			pointer = nil
		}
		checkpoint(before, pointer, false)
		check(0, 0)
	}
	// An unqualified pre-upgrade prefix must not become proven merely because
	// the next group is correct and native ancestry is available.
	checkpoint(2, &second, false)
	check(0, 0)
}

func TestMaintenanceIdentityBinding(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	s := TableSnapshot{TableUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", MetadataLocation: "s3://bucket/t/metadata/a.metadata.json", SnapshotID: 12, parentKnown: true, parentSnapshotID: 30, maintenanceIdentity: "exact-rewrite-identities-v1", maintenanceOperation: "job"}
	a := &Admission{control: db, namespace: fmt.Sprintf("maintenance-identity-%d", time.Now().UnixNano()), store: &Store{load: func(context.Context, string) (TableSnapshot, error) { return s, nil }}}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	parent := integerTotals{Namespace: a.namespace, Scope: scope, UUID: s.TableUUID, Snapshot: 30, Live: 2, Fields: []integerTotal{{Path: []string{"qty"}, Sum: "-15"}}}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_sources(namespace,scope,table_uuid,snapshot_id,version,live_rows,integer_totals) VALUES($1,$2,$3,30,$4,2,$5)`, a.namespace, scope, s.TableUUID, mutationIdentityVersion, parent.encode()); err != nil {
		t.Fatal(err)
	}
	j := MaintenanceJob{Collection: c, Base: MaintenanceBase{TableUUID: s.TableUUID, Snapshot: 30}, Operation: "job"}
	out := MaintenanceOutcome{Snapshot: 12}
	good := s
	for _, kind := range []string{"legacy", "wrong-operation", "wrong-parent", "wrong-uuid", "wrong-result"} {
		s = good
		switch kind {
		case "legacy":
			s.maintenanceIdentity = ""
		case "wrong-operation":
			s.maintenanceOperation = "other"
		case "wrong-parent":
			s.parentSnapshotID = 99
		case "wrong-uuid":
			s.TableUUID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
		case "wrong-result":
			s.SnapshotID = 13
		}
		if cut, err := a.maintenanceIdentityCut(ctx, j, out); err != nil || cut != nil {
			t.Fatal(kind, cut, err)
		}
	}
	s = good
	cut, err := a.maintenanceIdentityCut(ctx, j, out)
	if err != nil || cut == nil {
		t.Fatal(cut, err)
	}
	for _, mode := range []string{"identity-only", "corrupt", "rollback", "commit"} {
		commit := mode == "commit"
		cut.maintenanceContent = maintenanceContentVersion
		if mode == "identity-only" {
			cut.maintenanceContent = ""
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if mode == "corrupt" {
			if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.record_identity_sources SET integer_totals='bad' WHERE namespace=$1`, a.namespace); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
		}
		if err = a.carryMaintenanceIdentity(ctx, tx, j, cut); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		var wire []byte
		if err = tx.QueryRowContext(ctx, `SELECT integer_totals FROM lake_admission.record_identity_sources WHERE namespace=$1 AND snapshot_id=12`, a.namespace).Scan(&wire); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if mode == "identity-only" || mode == "corrupt" {
			if len(wire) != 0 {
				tx.Rollback()
				t.Fatal(mode, "invalid proof carried")
			}
		} else if total := decodeIntegerTotals(wire, a.namespace, scope, s.TableUUID, 12, 0, 2); total == nil || total.Fields[0].Sum != "-15" {
			tx.Rollback()
			t.Fatal(mode, total)
		}
		if commit {
			err = tx.Commit()
		} else {
			err = tx.Rollback()
		}
		if err != nil {
			t.Fatal(err)
		}
		var got int64
		if err = db.QueryRowContext(ctx, `SELECT snapshot_id FROM lake_admission.record_identity_sources WHERE namespace=$1`, a.namespace).Scan(&got); err != nil {
			t.Fatal(err)
		}
		want := int64(30)
		if commit {
			want = 12
		}
		if got != want {
			t.Fatal(got, want)
		}
	}
}
