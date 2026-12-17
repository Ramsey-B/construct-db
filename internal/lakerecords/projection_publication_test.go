package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestProjectionPublicationBinding(t *testing.T) {
	root := projectionArtifact{Version: queryspec.TypedArtifactVersion, TableUUID: "table", SnapshotID: 1, Location: "s3://bucket/root.parquet", LayoutHash: hashString("layout"), RowCount: 3, FileCount: 2, FilesHash: hashString("files")}
	p := projectionPublication{projectionPublicationVersion, "namespace", "scope", root, projectionUnitValidationVersion, mutationIdentityVersion, "", "", 0}
	wire, _ := json.Marshal(p)
	if got, err := decodeProjectionPublication(wire, "namespace", "scope", root, mutationIdentityVersion); err != nil || got == nil || *got != p {
		t.Fatal(got, err)
	}
	for name, mutate := range map[string]func(*projectionPublication){
		"version":    func(p *projectionPublication) { p.Version = "future" },
		"namespace":  func(p *projectionPublication) { p.Namespace = "another" },
		"scope":      func(p *projectionPublication) { p.Scope = "another" },
		"units":      func(p *projectionPublication) { p.Units = "old" },
		"identity":   func(p *projectionPublication) { p.Identities = "unknown" },
		"ranges":     func(p *projectionPublication) { p.Ranges = projectionRangeDirectoryVersion },
		"bits":       func(p *projectionPublication) { p.RangeBits = 4 },
		"source":     func(p *projectionPublication) { p.Artifact.TableUUID = "other" },
		"snapshot":   func(p *projectionPublication) { p.Artifact.SnapshotID++ },
		"format":     func(p *projectionPublication) { p.Artifact.Version = queryspec.ScalarArtifactVersion },
		"layout":     func(p *projectionPublication) { p.Artifact.LayoutHash = hashString("other") },
		"location":   func(p *projectionPublication) { p.Artifact.Location += "other" },
		"rows":       func(p *projectionPublication) { p.Artifact.RowCount++ },
		"files":      func(p *projectionPublication) { p.Artifact.FileCount++ },
		"membership": func(p *projectionPublication) { p.Artifact.FilesHash = hashString("other") },
	} {
		t.Run(name, func(t *testing.T) {
			bad := p
			mutate(&bad)
			b, _ := json.Marshal(bad)
			if _, err := decodeProjectionPublication(b, "namespace", "scope", root, mutationIdentityVersion); !errors.Is(err, ErrEvidence) {
				t.Fatal("mismatched evidence accepted", err)
			}
		})
	}
	for _, wire := range [][]byte{[]byte("null"), []byte("{}"), []byte("invalid"), make([]byte, (32<<10)+1)} {
		if _, err := decodeProjectionPublication(wire, "namespace", "scope", root, mutationIdentityVersion); !errors.Is(err, ErrEvidence) {
			t.Fatal("invalid evidence accepted", err)
		}
	}
	if p, err := decodeProjectionPublication(nil, "namespace", "scope", root, mutationIdentityVersion); err != nil || p != nil {
		t.Fatal("legacy was promoted or rejected", p, err)
	}
}

func TestProjectionPublicationProtectedReads(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/table/metadata/one.metadata.json", projections: []scalarProjection{subtreeLayout(t)}}
	keyField := QueryField{Path: []string{"key"}, Type: "string"}
	snapshot.projections[0].Fields = append(snapshot.projections[0].Fields, keyField)
	load := func(context.Context, string) (TableSnapshot, error) { return snapshot, nil }
	a := &Admission{control: db, namespace: fmt.Sprintf("publication-read-%d", time.Now().UnixNano()), store: &Store{load: load, prefix: "lake.generic"}}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_work(namespace,scope,requested,attempt,lease_until) VALUES($1,$2,1,1,'infinity')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	w := projectionArtifactWork{Collection: c, Scope: scope, Version: 1, Attempt: 1}
	root, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.registerProjectionArtifact(ctx, w, root); err != nil {
		t.Fatal(err)
	}
	unit := schemacatalog.SourceUnit{ID: hashString("unit"), Version: hashString("version"), MaxRecords: 1}
	f, reused, err := a.reserveProjectionFile(ctx, w, root, snapshot, unit, 1)
	if err != nil || reused {
		t.Fatal(reused, err)
	}
	f.RowCount = 1
	fields := projectionFieldEvidence{Version: projectionFieldVersion, Layout: root.LayoutHash, Rows: 1, Live: 1}
	for _, field := range snapshot.projections[0].Fields {
		formats := []string{""}
		if field.Type == "string" {
			formats = append(formats, "iso-date", "rfc3339-date-time")
		}
		for _, format := range formats {
			field.Format = format
			fields.Fields = append(fields.Fields, projectionFieldCount{Field: field})
			if field.Type == "string" && field.Array == nil && format == "" {
				fields.Fields[len(fields.Fields)-1].KeyInputs = &schemacatalog.KeyInputEvidence{Version: schemacatalog.KeyInputEvidenceVersion}
			}
		}
	}
	if err = a.sealProjectionFile(ctx, w, root.Location, f, &fields, projectionIdentityRange{Min: "id", Max: "id"}); err != nil {
		t.Fatal(err)
	}
	root.FileCount, root.RowCount = 1, 1
	root.FilesHash = queryspec.ArtifactFilesPrefix(queryspec.ArtifactFilesSeed(root), f)
	if err = a.finishProjectionArtifact(ctx, w, root, nil); err != nil {
		t.Fatal(err)
	}
	var wire []byte
	if err = db.QueryRowContext(ctx, `SELECT publication_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&wire); err != nil {
		t.Fatal(err)
	}
	if p, err := decodeProjectionPublication(wire, a.namespace, scope, root, projectionDisjointIdentityVersion); err != nil || p == nil || p.FieldsHash == "" {
		t.Fatal("publication not bound", p, err)
	}
	r, err := NewQueryReader(a, load, QueryReaderOptions{ProtectCuts: true, UsePublishedFieldContracts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	cut := QueryCut{reader: r, tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	if err = r.registerCut(ctx, &cut, nil); err != nil {
		t.Fatal(err)
	}
	defer r.ReleaseCut(ctx, cut)
	if err = r.loadCutSnapshots(ctx, &cut, []string{"c"}); err != nil {
		t.Fatal(err)
	}
	if err = r.finalizeCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	wantContracts := true
	read := func(want error) {
		t.Helper()
		if want != ErrQueryCut {
			loaded, err := r.withPublishedFieldContracts(ctx, cut)
			if !errors.Is(err, want) {
				t.Fatalf("contract reload got %v, want %v", err, want)
			}
			if err == nil {
				s := loaded.tables["c"]
				if s.publishedFor("t", "c") != wantContracts || s.publishedFor("other", "c") {
					t.Fatal("publication scope/legacy admission")
				}
				if s.rangeDirectory != wantContracts {
					t.Fatal("directory authority was not rebound with publication")
				}
				if got := s.fieldContracts.Covers(root, snapshot.projections, []QueryField{snapshot.projections[0].Fields[0]}); got != wantContracts {
					t.Fatalf("reloaded compatible contract: got %t, want %t", got, wantContracts)
				}
				tr := &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{"k"}, Separator: ":"}
				if got := s.fieldContracts.CoversTransform(root, snapshot.projections, tr, map[string]QueryField{"k": keyField}); got != wantContracts {
					t.Fatalf("reloaded key contract: got %t, want %t", got, wantContracts)
				}
			}
		}
		id, err := r.beginCutExecution(ctx, cut)
		if !errors.Is(err, want) {
			t.Fatalf("read got %v, want %v", err, want)
		}
		if id != "" {
			if err := r.finishCutExecution(cut, id); err != nil {
				t.Fatal(err)
			}
		}
		var uses int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1`, a.namespace).Scan(&uses); err != nil || uses != 0 {
			t.Fatal("read leaked execution protection", uses, err)
		}
	}
	read(nil)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET range_directory_bits=4 WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	read(ErrEvidence)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET range_directory_bits=0 WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET range_directory_version='wrong' WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	read(ErrEvidence)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET range_directory_version=$3 WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, projectionRangeDirectoryVersion); err != nil {
		t.Fatal(err)
	}
	// A plausible but different count is still not the published evidence.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET field_evidence=jsonb_set(field_evidence,'{fields,0,invalid}','1') WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	read(ErrEvidence)
	if err = r.finalizeCut(ctx, cut); !errors.Is(err, ErrEvidence) {
		t.Fatal("finalization accepted changed fields", err)
	}
	fieldWire, _ := json.Marshal(fields)
	// Altering the optional key mask is also a publication violation, not a
	// reason to silently bypass or downgrade input validation.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET field_evidence=jsonb_set($3::jsonb,'{fields,4,key_inputs,invalid}','1') WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, string(fieldWire)); err != nil {
		t.Fatal(err)
	}
	read(ErrEvidence)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET field_evidence=$3::jsonb WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, string(fieldWire)); err != nil {
		t.Fatal(err)
	}
	read(nil)
	// Corrupt the server descriptor after capture. The old pin alone must not
	// authorize it, and a failed check must leave no execution registration.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET publication_binding=jsonb_set(publication_binding,'{artifact,row_count}','2') WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	read(ErrEvidence)
	if err = r.loadCutSnapshots(ctx, &cut, []string{"c"}); !errors.Is(err, ErrEvidence) {
		t.Fatal("capture accepted bad publication", err)
	}
	// Reconstruct a retained cursor: no private publication evidence survives
	// serialization. Execution must reload it from the exact historical owner.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET publication_binding=$3::jsonb,state='reclaim' WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, string(wire)); err != nil {
		t.Fatal(err)
	}
	cut = (recordCursorState{Scope: c, Pin: cut.pin, Tables: map[string]cursorTable{"c": {Snapshot: snapshot, Projections: snapshot.projections, Artifact: &root}}}).cut(r)
	read(nil)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='deleting' WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	read(ErrEvidence)
	// Legacy roots remain readable, but nil is not synthesized into a proof.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',publication_binding=NULL WHERE namespace=$1 AND location=$2`, a.namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	wantContracts = false
	read(nil)
	// Expiration cannot release an execution already admitted under this seal.
	// Remove only this fixture's current pointer to model a superseded root.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET publication_binding=$3::jsonb WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, string(wire)); err != nil {
		t.Fatal(err)
	}
	cut, err = r.withPublishedFieldContracts(ctx, cut)
	if err != nil || !cut.tables["c"].publishedFor("t", "c") {
		t.Fatal("reload before race", err)
	}
	id, err := r.beginCutExecution(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifacts WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET publication_binding=$3::jsonb,ready_at=clock_timestamp() WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, string(wire)); err != nil {
		t.Fatal(err)
	}
	// Start release and reclamation together on separate database connections.
	// Either ordering must preserve the active execution, including its child.
	start := make(chan struct{})
	released := make(chan error, 1)
	type outcome struct {
		claim projectionArtifactReclaim
		found bool
		err   error
	}
	claimed := make(chan outcome, 2)
	go func() { <-start; released <- r.ReleaseCut(ctx, cut) }()
	go func() {
		<-start
		c, found, err := a.claimProjectionArtifactReclaim(ctx, false)
		claimed <- outcome{c, found, err}
	}()
	close(start)
	if err := <-released; err != nil {
		t.Fatal(err)
	}
	if got := <-claimed; got.err != nil || got.found {
		t.Fatal("concurrent reclaimer passed active read", got)
	}
	if _, found, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || found {
		t.Fatal("reclaimer passed active read", found, err)
	}
	if err = r.finishCutExecution(cut, id); err != nil {
		t.Fatal(err)
	}
	// Two reclaimers contend after execution completion. Exactly one may own
	// the deletion lease; the previously compiled capability cannot revive it.
	start = make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			c, found, err := a.claimProjectionArtifactReclaim(ctx, false)
			claimed <- outcome{c, found, err}
		}()
	}
	close(start)
	winners := 0
	for i := 0; i < 2; i++ {
		got := <-claimed
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.found {
			winners++
			if got.claim.Location != root.Location {
				t.Fatal("unexpected claim", got)
			}
		}
	}
	if winners != 1 {
		t.Fatal("deletion lease winners", winners)
	}
	read(ErrQueryCut)
}
