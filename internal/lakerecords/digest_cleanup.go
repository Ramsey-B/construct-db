package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

// EnableRangeCleanup shares the derived-table executor and its exact version
// checks. Only the joint range publisher owns all three physical tables.
func (w *CountSummaryProjectionWorker) EnableRangeCleanup(exec *MaintenanceCommand) {
	w.rangeCleanup = exec
}

// The count work lease excludes new joint publications. Readers arriving
// after this statement can only pin a published cut and load the current
// metadata. An unresolved earlier capture defers metadata rotation.
func (a *Admission) digestPins(ctx context.Context, tenant, table string, base TableSnapshot) (map[int64]bool, map[string]bool, error) {
	rows, err := a.control.QueryContext(ctx, `WITH cuts AS (
 SELECT values_table_name,values_table_uuid,values_snapshot,''::text,false FROM lake_admission.count_summary_projections WHERE namespace=$1 AND tenant=$2
 UNION ALL SELECT fields_table_name,fields_table_uuid,fields_snapshot,'',false FROM lake_admission.count_summary_projections WHERE namespace=$1 AND tenant=$2
 UNION ALL SELECT table_name,table_uuid,snapshot_id,'',false FROM lake_admission.membership_projections WHERE namespace=$1 AND tenant=$2
 UNION ALL SELECT v.name,v.uuid,v.snap,coalesce(v.location,''),true FROM lake_admission.count_summary_projection_pins p
 CROSS JOIN LATERAL (VALUES(p.values_table_name,p.values_table_uuid,p.values_snapshot,p.values_metadata_location),
 (p.fields_table_name,p.fields_table_uuid,p.fields_snapshot,p.fields_metadata_location)) v(name,uuid,snap,location)
 WHERE p.namespace=$1 AND p.tenant=$2 AND (p.until_at>clock_timestamp() OR EXISTS(
 SELECT 1 FROM lake_admission.count_summary_projection_uses u WHERE u.namespace=p.namespace AND u.token=p.token))
 UNION ALL SELECT table_name,table_uuid,snapshot_id,coalesce(metadata_location,''),true FROM lake_admission.membership_projection_pins p
 WHERE p.namespace=$1 AND p.tenant=$2 AND (p.until_at>clock_timestamp() OR EXISTS(
 SELECT 1 FROM lake_admission.membership_projection_uses u WHERE u.namespace=p.namespace AND u.token=p.token))
 ) SELECT uuid,snap,location,pin FROM cuts AS t(name,uuid,snap,location,pin) WHERE name=$3`, a.namespace, tenant, table)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	ids := map[int64]bool{}
	locations := map[string]bool{}
	for rows.Next() {
		var uuid, snap, location string
		var pin bool
		if err = rows.Scan(&uuid, &snap, &location, &pin); err != nil {
			return nil, nil, err
		}
		id, e := strconv.ParseInt(snap, 10, 64)
		if e != nil || id <= 0 || uuid != base.TableUUID {
			return nil, nil, ErrEvidence
		}
		ids[id] = true
		if pin {
			locations[location] = true
		}
	}
	return ids, locations, rows.Err()
}

var managedDigestFile = regexp.MustCompile(`^[0-9a-f]{64}/(fields|-?[0-9]+)/[0-9a-f]{64}\.parquet$`)

// Take one bounded turn on the largest history. Only a matching three-head
// checkpoint can reach this point. Partial registration always reconciles
// before another cleanup can run.
func (w *CountSummaryProjectionWorker) cleanupRanges(ctx context.Context, work membershipProjectionWork, tables [3]string, heads [3]TableSnapshot) error {
	idx := 0
	for i := range heads {
		if heads[i].snapshotCount > heads[idx].snapshotCount {
			idx = i
		}
	}
	base, table := heads[idx], tables[idx]
	if base.snapshotCount < 16 {
		return nil
	}
	a := w.admission
	ids, locations, err := a.digestPins(ctx, work.Tenant, table, base)
	if err != nil {
		return err
	}
	db, err := w.lake.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	budget := maxRetentionMetadataBytes
	m, err := readRetentionMetadata(ctx, db, base, &budget)
	if err != nil || m.Current != base.SnapshotID {
		return errors.Join(ErrEvidence, err)
	}
	expire, retain := rawExpiry(m, ids)
	if len(expire) == 0 {
		return nil
	}
	for id := range ids {
		if !slices.Contains(retain, id) {
			return ErrEvidence
		}
	}
	files, n, err := fieldValueReclaimManifestSelection(ctx, db, base, m, expire, retain, maxRetentionMetadataBytes, true)
	if err != nil {
		return err
	}
	retain = append(retain, expire[n:]...)
	expire = expire[:n]
	slices.Sort(expire)
	slices.Sort(retain)
	// Legacy mixed-owner payloads are never adopted for deletion.
	prefix := strings.TrimRight(base.registrationLocation, "/") + "/data/digest/"
	files = slices.DeleteFunc(files, func(p string) bool {
		return strings.HasSuffix(p, ".parquet") && (!strings.HasPrefix(p, prefix) || !managedDigestFile.MatchString(strings.TrimPrefix(p, prefix)))
	})
	s := RetentionSelection{Base: base, Generation: work.Attempt, ExpireSnapshots: expire, RetainedSnapshots: retain, CandidateFiles: files, RetainedFiles: -1, Reachability: manifestGraphProof}
	s.planRotation(m, locations, maxCleanupObjectBinding)
	s.Digest = retentionDigest(s, nil)
	if _, err = expirationFrame(s); err != nil {
		return err
	}
	job := CleanupJob{Collection: jsonprofile.Collection{TenantID: a.namespace, CollectionID: table}, PhysicalTable: table, Selection: s, RequireObjects: true, State: "prepared"}
	binding, err := w.rangeCleanup.BindObjects(ctx, job)
	if err != nil || !validCleanupBinding(job, binding) {
		return errors.Join(ErrEvidence, err)
	}
	job.State = ""
	job.Objects = &binding
	op, err := a.saveRangeOperation(ctx, work, "expire", job, nil)
	if err != nil {
		return err
	}
	return w.finishRangeCleanup(ctx, work, op)
}

func (w *CountSummaryProjectionWorker) finishRangeCleanup(ctx context.Context, work membershipProjectionWork, op rangeOperation) error {
	a := w.admission
	if w.rangeCleanup == nil {
		return ErrEvidence
	}
	state := "expiring"
	if op.kind == "delete" {
		state = "deleting"
	}
	var frozen CleanupJob
	if json.Unmarshal(op.payload, &frozen) != nil {
		return ErrEvidence
	}
	job, err := decodeDerivedCleanup(frozen.Selection.Generation, state, op.payload, op.cursor)
	if err != nil || !slices.Contains(digestTables(a.namespace, work.Tenant), job.PhysicalTable) || job.Collection.TenantID != a.namespace {
		return errors.Join(ErrEvidence, err)
	}
	if op.kind == "expire" {
		after, e := w.rangeCleanup.ExpireMetadata(ctx, job)
		if e != nil {
			return e
		}
		if !validSnapshot(after) || after.TableUUID != job.Selection.Base.TableUUID || after.SnapshotID != job.Selection.Base.SnapshotID || after.MetadataLocation == job.Selection.Base.MetadataLocation {
			return ErrEvidence
		}
		if err = a.advanceRangeOperation(ctx, work, &op, "delete", 0); err != nil {
			return err
		}
		job.State = "deleting"
	}
	for op.cursor < len(job.Objects.Objects) {
		n := min(maxDeleteBatch, len(job.Objects.Objects)-op.cursor)
		job.CompletedObjects = op.cursor
		if err = w.rangeCleanup.DeleteObjects(ctx, job, n); err != nil {
			return err
		}
		if err = a.advanceRangeOperation(ctx, work, &op, "delete", op.cursor+n); err != nil {
			return err
		}
	}
	return a.advanceRangeOperation(ctx, work, &op, "", 0)
}
