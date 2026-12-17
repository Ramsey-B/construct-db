package lakerecords

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// This is intra-capture concurrency, not a cache or a shared retention lease.
// Each request still loads fresh authoritative pointers. No goroutine survives
// this call, and a failed member never partially fills or finalizes the vector.
func (r *QueryReader) loadCutSnapshots(ctx context.Context, cut *QueryCut, collections []string) error {
	defer queryPhase(ctx, "capture_catalog_batch", -1)()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	loaded := make([]TableSnapshot, len(collections))
	var first error
	var once sync.Once
	var workers sync.WaitGroup
	concurrency := min(2, len(collections))
	for lane := 0; lane < concurrency; lane++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := lane; i < len(collections); i += concurrency {
				if ctx.Err() != nil {
					return
				}
				table, err := tableName(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: collections[i]})
				var snapshot TableSnapshot
				if err == nil {
					snapshot, err = r.load(ctx, table)
				}
				if err == nil && !validSnapshot(snapshot) {
					err = ErrQueryCut
				}
				if err != nil {
					once.Do(func() { first = err; cancel() })
					return
				}
				snapshot.projections = queryspec.CloneProjectionLayout(snapshot.projections)
				loaded[i] = snapshot
			}
		}()
	}
	workers.Wait()
	if first != nil {
		return first
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, name := range collections {
		if err := r.bindSchemaContent(ctx, jsonprofile.Collection{TenantID: cut.tenant, CollectionID: name}, &loaded[i]); err != nil {
			return err
		}
		cut.tables[name] = loaded[i]
	}
	if r.admission == nil || r.admission.control == nil {
		return nil
	}
	// One bounded control-plane lookup attaches optional rebuildable sidecars to
	// this exact source vector. Stale descriptors are normal under writes and are
	// ignored; a descriptor claiming this exact snapshot must validate fully.
	args, placeholders, scopes := r.cutLookup(cut, collections)
	if r.publishedFieldContracts {
		if err := r.attachCutIdentities(ctx, cut, args, placeholders, scopes); err != nil {
			return err
		}
	}
	return r.attachCutArtifacts(ctx, cut, args, placeholders, scopes)
}

// A cursor can outlive preparation of its original Iceberg snapshots. Only
// look up missing descriptors. Never switch an existing binding, load a new
// head, or persist the execution's choice into cursor state.
func (r *QueryReader) preparedCursorCut(ctx context.Context, cut QueryCut) (QueryCut, error) {
	if !cut.restoredCursor || !r.protectCuts || !r.publishedFieldContracts || r.rawBaseline || cut.pin == "" {
		return cut, nil
	}
	var missing []string
	for name, s := range cut.tables {
		if s.projectionArtifact == nil && cut.artifactLocations[name] == "" && s.SnapshotID > 0 && len(s.projections) > 0 {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return cut, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	args, placeholders, scopes := r.cutLookup(&cut, missing)
	out := cut
	out.tables = maps.Clone(cut.tables)
	if err := r.attachCutArtifacts(ctx, &out, args, placeholders, scopes); err != nil {
		return cut, err
	}
	for _, name := range missing {
		if out.tables[name].projectionArtifact != nil {
			queryPhase(ctx, "cursor_prepared", -1)()
		}
	}
	return out, nil
}

func (r *QueryReader) attachCutArtifacts(ctx context.Context, cut *QueryCut, args []any, placeholders []string, scopes map[string]string) error {
	rows, err := r.admission.control.QueryContext(ctx, `SELECT p.scope,p.version,p.table_uuid,p.snapshot_id,p.location,p.layout_hash,p.row_count,p.file_count,p.files_hash,
o.publication_binding,coalesce(o.record_identity_validation,'')
FROM lake_admission.projection_artifacts p LEFT JOIN lake_admission.projection_artifact_objects o ON o.namespace=p.namespace AND o.location=p.location
WHERE p.namespace=$1 AND p.scope IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var scope string
		var a projectionArtifact
		var publication []byte
		var identity string
		if err = rows.Scan(&scope, &a.Version, &a.TableUUID, &a.SnapshotID, &a.Location, &a.LayoutHash, &a.RowCount, &a.FileCount, &a.FilesHash, &publication, &identity); err != nil {
			return err
		}
		name, ok := scopes[scope]
		if !ok {
			return ErrEvidence
		}
		snapshot := cut.tables[name]
		if a.TableUUID != snapshot.TableUUID || a.SnapshotID != snapshot.SnapshotID {
			continue
		}
		if !validProjectionArtifact(a, snapshot) {
			return ErrEvidence
		}
		binding, err := decodeProjectionPublication(publication, r.admission.namespace, scope, a, identity)
		if err != nil {
			return err
		}
		if cut.restoredCursor && (binding == nil || binding.FieldsHash == "") {
			// An unsealed legacy output cannot improve a restored cursor.
			continue
		}
		snapshot.projectionArtifact = &a
		cut.tables[name] = snapshot
	}
	if err = rows.Err(); err != nil {
		return err
	}
	return nil
}

func (r *QueryReader) cutLookup(cut *QueryCut, collections []string) ([]any, []string, map[string]string) {
	args := []any{r.admission.namespace}
	placeholders := make([]string, 0, len(collections))
	scopes := make(map[string]string, len(collections))
	for _, name := range collections {
		scope := scopeKey(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: name})
		args = append(args, scope)
		placeholders = append(placeholders, fmt.Sprintf("$%d", len(args)))
		scopes[scope] = name
	}
	return args, placeholders, scopes
}

func (r *QueryReader) attachCutIdentities(ctx context.Context, cut *QueryCut, args []any, placeholders []string, scopes map[string]string) error {
	identityArgs := append(append([]any(nil), args...), mutationIdentityVersion)
	rows, err := r.admission.control.QueryContext(ctx, `SELECT i.scope,i.table_uuid,i.snapshot_id,coalesce(i.live_rows,-1),i.integer_totals,
coalesce(b.state='published' AND b.identity_uuid=i.table_uuid AND b.head_partitions>0,false)
FROM lake_admission.record_identity_sources i LEFT JOIN lake_admission.bulk_imports b USING(namespace,scope)
WHERE i.namespace=$1 AND i.scope IN (`+strings.Join(placeholders, ",")+fmt.Sprintf(") AND i.version=$%d", len(identityArgs)), identityArgs...)
	if err != nil {
		return err
	}
	for rows.Next() {
		var scope, uuid string
		var snapshotID, live int64
		var totals []byte
		var rawBulkImport bool
		if err = rows.Scan(&scope, &uuid, &snapshotID, &live, &totals, &rawBulkImport); err != nil {
			rows.Close()
			return err
		}
		name := scopes[scope]
		snapshot := cut.tables[name]
		if snapshot.TableUUID == uuid && snapshot.SnapshotID == snapshotID && snapshotID > 0 {
			snapshot.rawIdentityVerified = true
			if !r.rawBaseline {
				snapshot.integerTotals = decodeIntegerTotals(totals, r.admission.namespace, scope, uuid, snapshotID, 0, live)
			}
			snapshot.rawBulkImport = rawBulkImport
			cut.tables[name] = snapshot
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	return nil
}
