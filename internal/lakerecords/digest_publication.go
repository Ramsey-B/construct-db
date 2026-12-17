package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"sort"

	"jsonstorage/internal/fieldvalue"
)

// Order is always value counts, field counts, membership. A manifest is
// reusable only while all three physical heads match its committed vector.
type digestManifest struct {
	Cuts        [3]fieldvalue.SourceCut
	Collections map[string]digestCollection
}

func (w *CountSummaryProjectionWorker) EnableRangePublication(ctx context.Context, lake *MembershipProjectionLake) error {
	a := w.admission
	if lake == nil || lake.admission != a || a.store.projectionPublisher == nil || a.store.projectionPreparation == nil {
		return ErrEvidence
	}
	// During migration a standalone membership request may outlive its count job.
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work c SET requested=c.requested+1
 FROM lake_admission.membership_projection_work m WHERE c.namespace=$1 AND c.namespace=m.namespace AND c.tenant=m.tenant
 AND c.requested=c.completed AND m.requested>m.completed`, a.namespace)
	if err == nil {
		w.membership = lake
	}
	return err
}

func (a *Admission) digestBase(ctx context.Context, tenant string, heads [3]TableSnapshot) (digestManifest, error) {
	var old digestManifest
	var wire []byte
	var checksum string
	err := a.control.QueryRowContext(ctx, "SELECT manifest,checksum FROM lake_admission.digest_range_manifests WHERE namespace=$1 AND tenant=$2", a.namespace, tenant).Scan(&wire, &checksum)
	if errors.Is(err, sql.ErrNoRows) {
		return old, nil
	}
	if err != nil {
		return old, err
	}
	if (checksum != digestCheckpointHash(wire) && checksum != hashString(string(wire))) || json.Unmarshal(wire, &old) != nil {
		return digestManifest{}, nil
	}
	for i, h := range heads {
		if h.SnapshotID <= 0 || old.Cuts[i].TableUUID != h.TableUUID || old.Cuts[i].Snapshot != fmtSnapshot(h.SnapshotID) {
			return digestManifest{}, nil
		}
	}
	return old, nil
}

type digestFiles map[string]BulkRegistrationFile

func (m digestManifest) files() [3]digestFiles {
	out := [3]digestFiles{{}, {}, {}}
	for _, c := range m.Collections {
		out[1][c.Fields.Source] = c.Fields
		for _, pair := range c.Ranges {
			out[0][pair.Values.Source] = pair.Values
			out[2][pair.Members.Source] = pair.Members
		}
	}
	return out
}

// After a lost reply or a source conflict the native head may already
// reference some (or all) of the freshly rebuilt objects. Iceberg rejects
// removing and adding the same path even in a single replacement. Recover
// only the physical file set here, never a logical count or coverage claim.
// Every surviving file must have a fresh, immutable upload receipt.
func (l *MembershipProjectionLake) recoverDigestFiles(ctx context.Context, head TableSnapshot, rebuilt digestFiles) (digestFiles, error) {
	db, err := l.open(ctx)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT file_path, record_count, content FROM iceberg_metadata(?,snapshot_from_id:=?) WHERE status!='DELETED'`, head.MetadataLocation, head.SnapshotID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	current := digestFiles{}
	for rows.Next() {
		var path, content string
		var count int64
		if err = rows.Scan(&path, &count, &content); err != nil {
			return nil, err
		}
		// The DuckDB Iceberg extension labels manifest content 0 (data)
		// EXISTING. These projections must have no position/equality deletes.
		if content != "EXISTING" {
			return nil, ErrEvidence
		}
		if err = current.reconcile(path, count, rebuilt); err != nil {
			return nil, err
		}
	}
	return current, rows.Err()
}

func (current digestFiles) reconcile(path string, count int64, rebuilt digestFiles) error {
	if _, exists := current[path]; exists || path == "" || count < 0 {
		return ErrEvidence
	}
	if file, keep := rebuilt[path]; keep {
		if file.Source != path || file.Rows != count || file.ETag == "" || file.Bytes <= 0 || !countSummaryHexDigest(file.Digest) {
			return ErrEvidence
		}
		current[path] = file
	} else {
		// The only use of a stale entry is to remove its exact native path.
		current[path] = BulkRegistrationFile{Source: path, Rows: count}
	}
	return nil
}

// Native commits can span pages. A crash leaves the last PG vector readable.
// A different native head on retry forces bootstrap, never a partial delta.
func (l *MembershipProjectionLake) replaceRanges(ctx context.Context, table string, head TableSnapshot, old, next digestFiles) (fieldvalue.SourceCut, error) {
	cut := fieldvalue.SourceCut{TableUUID: head.TableUUID, Snapshot: fmtSnapshot(head.SnapshotID)}
	if len(old) == 0 && head.SnapshotID > 0 {
		var err error
		err = timeCountSummaryPhase(ctx, "count_ranges_reconcile", func() error {
			old, err = l.recoverDigestFiles(ctx, head, next)
			return err
		})
		if err != nil {
			return cut, err
		}
	}
	var added []BulkRegistrationFile
	var removed []string
	for path, file := range next {
		if prev, ok := old[path]; !ok {
			added = append(added, file)
		} else if prev != file {
			return cut, ErrEvidence
		}
	}
	for path := range old {
		if _, ok := next[path]; !ok {
			removed = append(removed, path)
		}
	}
	sort.Strings(removed)
	sort.Slice(added, func(i, j int) bool { return added[i].Source < added[j].Source })
	snapshot := head.SnapshotID
	bootstrap := head.SnapshotID == 0
	for len(added)+len(removed) > 0 {
		// The 256-open registrar checks each new footer and Iceberg
		// opens it again. Reserve the other half for table metadata.
		n, r := min(len(added), 64), min(len(removed), 512)
		q := bulkRegisterRequest{Table: table, ExpectedUUID: head.TableUUID, ExpectedSnapshot: snapshot, Mode: "replace_owned", Bootstrap: bootstrap, Files: added[:n], Removed: removed[:r]}
		wire, err := json.Marshal(q)
		if err != nil {
			return cut, err
		}
		q.Operation = "ranges-" + hashString(string(wire))
		snapshot, err = l.owned(ctx, q)
		if err != nil {
			return cut, err
		}
		bootstrap = false
		added, removed = added[n:], removed[r:]
	}
	if snapshot <= 0 {
		return cut, ErrEvidence
	}
	cut.Snapshot = fmtSnapshot(snapshot)
	return cut, nil
}

func (w *CountSummaryProjectionWorker) publishRanges(ctx context.Context, work membershipProjectionWork, sources []fieldvalue.CountSummarySource, inputs []CountSummaryInputCut) error {
	a := w.admission
	members, err := a.MembershipProjectionSources(ctx, work.Tenant)
	if err != nil || len(members) != len(sources) {
		return errors.Join(err, ErrConflict)
	}
	for i, s := range sources {
		if !reflect.DeepEqual(s.Coverage, members[i].Coverage) {
			return ErrConflict
		}
	}
	// Resolve an interrupted standalone membership commit before taking its
	// native head as the bootstrap baseline.
	priorMembership, pending, err := a.membershipBuild(ctx, work.Tenant)
	if err != nil {
		return err
	}
	if pending != nil {
		var claim membershipProjectionWork
		claim.Tenant = work.Tenant
		err = a.control.QueryRowContext(ctx, `UPDATE lake_admission.membership_projection_work SET attempt=attempt+1,lease_until=clock_timestamp()+interval '5 minutes'
 WHERE namespace=$1 AND tenant=$2 AND lease_until<=clock_timestamp() AND pending_publication->'request'->>'operation'=$3 RETURNING attempt,requested`, a.namespace, work.Tenant, pending.Request.Operation).Scan(&claim.Attempt, &claim.Requested)
		if err != nil {
			return err
		}
		_, err = w.membership.resolveMembershipPending(ctx, claim, pending)
		if err = errors.Join(err, a.releaseMembershipProjectionWork(ctx, claim, 0)); err != nil {
			return err
		}
	}
	v, f, err := w.lake.Ensure(ctx, work.Tenant)
	if err != nil {
		return err
	}
	m, err := w.membership.Ensure(ctx, work.Tenant)
	if err != nil {
		return err
	}
	tables := [3]string{v, f, m}
	var heads [3]TableSnapshot
	for i, table := range tables {
		heads[i], err = w.lake.load(ctx, table)
		if err != nil {
			return err
		}
	}
	old, err := a.digestBase(ctx, work.Tenant, heads)
	if err != nil {
		return err
	}
	if w.rangeCleanup != nil && pending == nil && priorMembership.Table == "" && len(old.Collections) > 0 {
		if err = w.cleanupRanges(ctx, work, tables, heads); err != nil {
			return err
		}
	}
	next := digestManifest{Collections: make(map[string]digestCollection)}
	byName := map[string]CountSummaryInputCut{}
	for _, input := range inputs {
		for _, name := range input.Collections {
			byName[name] = input
		}
	}
	for _, s := range sources {
		name := s.Coverage.Collection
		input, ok := byName[name]
		if !ok || input.spark == nil {
			return ErrEvidence
		}
		next.Collections[name], err = w.buildDigestFragments(ctx, heads, input, s, old.Collections[name])
		if err != nil {
			return err
		}
	}
	// Scope the registrar to this lease without mutating the shared lake.
	registrar := *w.membership
	registrar.owned = func(ctx context.Context, q bulkRegisterRequest) (int64, error) {
		return w.registerRangePage(ctx, work, q)
	}
	before, after := old.files(), next.files()
	var rows [3]int64
	for i, files := range after {
		for _, file := range files {
			rows[i] += file.Rows
		}
		err = timeCountSummaryPhase(ctx, ([3]string{"count_ranges_values", "count_ranges_fields", "count_ranges_members"})[i], func() error {
			var e error
			next.Cuts[i], e = registrar.replaceRanges(ctx, tables[i], heads[i], before[i], files)
			return e
		})
		if err != nil {
			return err
		}
	}
	if rows[0] != rows[2] {
		return ErrEvidence
	}
	proof, err := fieldvalue.CountSummarySourceProof(sources)
	if err != nil {
		return err
	}
	mp, err := fieldvalue.MembershipSourceProof(members)
	if err != nil {
		return err
	}
	key := sources[0].Coverage.DigestKeyID
	counts := fieldvalue.CountSummaryProjection{Tenant: work.Tenant, Namespace: a.namespace, Generation: "g_" + proof, Values: next.Cuts[0], Fields: next.Cuts[1], Sources: sources, SourceProof: proof, ValueRows: rows[0], FieldRows: rows[1], Layout: fieldvalue.CountSummaryVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: key}
	membership := fieldvalue.MembershipProjection{Tenant: work.Tenant, Namespace: a.namespace, Generation: "g_" + mp, Projection: next.Cuts[2], Sources: members, SourceProof: mp, Rows: rows[2], Objects: len(after[2]), Layout: fieldvalue.MembershipProjectionVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: key}
	if !counts.Complete() || !membership.Complete() {
		return ErrEvidence
	}
	// Persist completed physical work before checking whether the source
	// vector is still current. A concurrent write can reject publication,
	// but the next owner can reuse unchanged collections and apply proven
	// transitions to these exact native heads. Readers never use this cache.
	if err = w.checkpointRanges(ctx, work, heads[1], old, next); err != nil {
		return err
	}
	return a.commitRanges(ctx, work, tables, counts, membership)
}

// Older publishers must reject compact ranges rather than interpret them
// with the historical fixed 64-way partition function.
func digestCheckpointHash(wire []byte) string {
	return hashString("digest-layout-v2\x00" + string(wire))
}

func (a *Admission) writeRangeCheckpoint(ctx context.Context, tx *sql.Tx, work membershipProjectionWork, next digestManifest) error {
	wire, err := json.Marshal(next)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.digest_range_manifests(namespace,tenant,manifest,checksum)
 VALUES($1,$2,$3,$4)
 ON CONFLICT(namespace,tenant) DO UPDATE SET manifest=excluded.manifest,checksum=excluded.checksum`, a.namespace, work.Tenant, wire, digestCheckpointHash(wire))
	return err
}

func (a *Admission) commitRanges(ctx context.Context, work membershipProjectionWork, tables [3]string, counts fieldvalue.CountSummaryProjection, membership fieldvalue.MembershipProjection) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var attempt int64
	// Lock in the same order as field publication. All bucket IO is complete.
	err = tx.QueryRowContext(ctx, `UPDATE lake_admission.membership_projection_work SET completed=requested,build_state=NULL
 WHERE namespace=$1 AND tenant=$2 AND pending_publication IS NULL AND lease_until<=clock_timestamp() RETURNING attempt`, a.namespace, work.Tenant).Scan(&attempt)
	if err != nil {
		return err
	}
	err = tx.QueryRowContext(ctx, `SELECT attempt FROM lake_admission.count_summary_projection_work
 WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp() FOR UPDATE`, a.namespace, work.Tenant, work.Attempt).Scan(&attempt)
	if err != nil {
		return err
	}
	if err = a.publishCountSummaryProjection(ctx, tx, tables[0], tables[1], counts); err != nil {
		return err
	}
	if err = a.publishMembershipTx(ctx, tx, tables[2], membership); err != nil {
		return err
	}
	return tx.Commit()
}
