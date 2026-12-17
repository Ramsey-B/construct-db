package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestTrinoPreparedAdmission(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("prepared_admission_%d", time.Now().UnixNano()), store: &Store{}}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, a.namespace, scopeKey(c)); err != nil {
		t.Fatal(err)
	}
	snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/table/metadata/one.metadata.json", projections: []scalarProjection{subtreeLayout(t)}}
	root, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	root.RowCount = 2
	snapshot.projectionArtifact = &root
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": snapshot}}
	r := &TrinoQueryReader{reader: &QueryReader{admission: a}, origin: "http://trino:8080"}
	raw := trino.TableName{Catalog: "lake", Schema: "generic", Table: "raw"}
	lookup := func(want bool, wantErr bool) {
		t.Helper()
		p, s, e := r.lookupPrepared(ctx, cut, "c", raw)
		if wantErr {
			if !errors.Is(e, ErrEvidence) {
				t.Fatal("invalid complete binding accepted", e)
			}
			return
		}
		if e != nil || (p != nil) != want || (s != nil) != want {
			t.Fatal(p, s, e)
		}
	}
	lookup(false, false)
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,1,$6,1,'current')`, a.namespace, scopeKey(c), root.Location, root.Version, root.TableUUID, root.LayoutHash); err != nil {
		t.Fatal(err)
	}
	lookup(false, false)
	ready := projectionRegistration{Artifact: root, Origin: r.origin, Table: "prepared_root", UUID: "00000000-0000-0000-0000-000000000002", Snapshot: 12, Cursor: 1, Rows: 2, Prefix: queryspec.ArtifactFilesSeed(root), Ready: true}
	write := func(s projectionRegistration) {
		t.Helper()
		if _, e := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET native_binding=$3::jsonb WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, s.wire()); e != nil {
			t.Fatal(e)
		}
	}
	pending := ready
	pending.Ready = false
	write(pending)
	lookup(false, false)
	write(ready)
	lookup(true, false)
	// Record and page admission must inspect the same captured binding as
	// aggregates. Previously both silently bypassed prepared lookup entirely.
	a.store.prefix = "lake.generic"
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { return snapshot, nil }, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	recordReader := &TrinoQueryReader{reader: reader, origin: r.origin}
	recordCut := cut
	recordCut.reader = reader
	invalidBinding := ready
	invalidBinding.Artifact.SnapshotID++
	write(invalidBinding)
	for _, page := range []bool{false, true} {
		var window *queryspec.RecordPageRequest
		limits := QueryLimits{Rows: 2, Bytes: 4096}
		if page {
			window = &queryspec.RecordPageRequest{Limits: queryspec.Limits(limits)}
		}
		_, e := recordReader.executeSources(ctx, recordCut, QueryCatalog{Tenant: "t"}, QueryPlan{Collection: "c", Output: "left", Mode: "records"}, limits, window, true)
		if !errors.Is(e, ErrEvidence) {
			t.Fatalf("page=%t bypassed invalid captured prepared binding: %v", page, e)
		}
	}
	write(ready)
	for _, mutate := range []func(*projectionRegistration){
		func(s *projectionRegistration) { s.Artifact.SnapshotID++ },
		func(s *projectionRegistration) { s.Origin = "http://other:8080" },
		func(s *projectionRegistration) { s.Retired = true },
		func(s *projectionRegistration) { s.Pending = &projectionRegistrationPage{} },
		func(s *projectionRegistration) { s.AppendOwner = "unresolved" },
		func(s *projectionRegistration) { s.Cursor++ },
		func(s *projectionRegistration) { s.Rows++ },
		func(s *projectionRegistration) { s.Table = "unsafe.name" },
	} {
		bad := ready
		mutate(&bad)
		write(bad)
		lookup(false, true)
	}
	write(ready)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	lookup(true, false) // A protected historical root remains usable.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='deleting' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	lookup(false, false)
}
