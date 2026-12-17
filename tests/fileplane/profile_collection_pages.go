package fileplane

// Large-fanout native profiling. File contributions are committed only at EOF;
// slice evidence is merged in bounded collection-key pages and exposed only by a
// generation-fenced completion manifest. No all-collection envelope is decoded.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/jsonprofile"
)

const profileCollectionPagesSQL = `
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS collection_paging BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS collection_after TEXT NOT NULL DEFAULT '';
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS collection_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS collection_complete BOOLEAN NOT NULL DEFAULT true;
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS collection_done BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS collection_unit_counts JSONB NOT NULL DEFAULT '{}';
CREATE TABLE IF NOT EXISTS qualification.file_profile_unit_collections (
 namespace TEXT NOT NULL,slice TEXT NOT NULL,unit_key TEXT NOT NULL,collection_key TEXT NOT NULL,collection TEXT NOT NULL,
 evidence BYTEA NOT NULL CHECK(octet_length(evidence)<=4194304),
 PRIMARY KEY(namespace,slice,unit_key,collection_key),
 FOREIGN KEY(namespace,slice,unit_key) REFERENCES qualification.file_profile_units ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE IF NOT EXISTS qualification.file_profile_collection_pages (
 namespace TEXT NOT NULL,slice TEXT NOT NULL,run_id TEXT NOT NULL,collection_key TEXT NOT NULL,collection TEXT NOT NULL,
 evidence BYTEA NOT NULL CHECK(octet_length(evidence)<=4194304),
 PRIMARY KEY(namespace,slice,run_id,collection_key),
 FOREIGN KEY(namespace,slice) REFERENCES qualification.file_profile_jobs ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS qualification.file_profile_collection_spans (
 namespace TEXT NOT NULL,slice TEXT NOT NULL,run_id TEXT NOT NULL,after_key TEXT NOT NULL,
 proof JSONB NOT NULL CHECK(octet_length(proof::text)<=16384),
 PRIMARY KEY(namespace,slice,run_id,after_key),
 FOREIGN KEY(namespace,slice) REFERENCES qualification.file_profile_jobs ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS file_profile_fanout_retry ON qualification.file_profile_jobs(namespace,queued_at,slice)
 WHERE status='refused' AND reason='profile collection fanout budget';
`

type pagedUnit struct {
	Version string `json:"version"`
	Key     string `json:"unit_key"`
	Count   int64  `json:"collections"`
}

type collectionSpan struct {
	Keys    []string `json:"keys"`
	Digests []string `json:"digests"`
	EOF     bool     `json:"eof"`
}

func isPagedUnit(b []byte) bool {
	var m pagedUnit
	return json.Unmarshal(b, &m) == nil && m.Version == "profile-unit-collections-v1"
}
func decodePagedUnit(key string, b []byte) (pagedUnit, error) {
	var m pagedUnit
	if len(b) > 1024 || json.Unmarshal(b, &m) != nil || m.Version != "profile-unit-collections-v1" || m.Key != key || m.Count < 0 || m.Count > profileUnitPhysicalRows {
		return m, jsonprofile.ErrEvidence
	}
	return m, nil
}

func validatePagedProfile(a *profileAttempt, s *SliceProfile) error {
	if s.Version != "slice-profile-paged-v1" || s.CollectionPages != a.Reader || s.CollectionCount < 0 || len(s.Collections) != 0 || s.Slice != a.Slice || s.Generation != a.Generation || s.RawSnapshot != a.Source.RawSnapshot || s.RouteVersion != a.Source.RouteVersion {
		return jsonprofile.ErrEvidence
	}
	if string(s.mergeState) != catalogHash("slice-profile-paged-v1", a.Namespace, a.Tenant, a.Prefix, s.CollectionPages, fmt.Sprint(s.Generation), fmt.Sprint(s.RawSnapshot), fmt.Sprint(s.RouteVersion), fmt.Sprint(s.CollectionCount), fmt.Sprint(s.Complete)) {
		return jsonprofile.ErrEvidence
	}
	return nil
}

func (p *Plane) enableProfilePaging(ctx context.Context, a *profileAttempt) (bool, error) {
	r, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_attempts SET collection_paging=true WHERE namespace=$1 AND token=$2`, a.Namespace, a.Token)
	return true, maintenanceOneRow(r, e)
}

// Lock only the short database page transaction, not remote reads or the domain.
func profilePageFence(ctx context.Context, tx *sql.Tx, a *profileAttempt) error {
	var token string
	if e := tx.QueryRowContext(ctx, `SELECT token FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$2 FOR SHARE`, a.Namespace, a.Token).Scan(&token); e != nil {
		return e
	}
	var generation int64
	e := tx.QueryRowContext(ctx, `SELECT generation FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2 AND generation=$3 AND status='pending' FOR KEY SHARE`, a.Namespace, a.Slice, a.Generation).Scan(&generation)
	return e
}

func (p *Plane) cleanupProfilePages(ctx context.Context, a *profileAttempt) (bool, error) {
	// Pending jobs expose no published pages. A previous reader's repeatable
	// snapshot retains its old rows through PostgreSQL MVCC during this cleanup.
	r, e := p.DB.ExecContext(ctx, `DELETE FROM qualification.file_profile_collection_pages p USING
	 (SELECT * FROM ((SELECT collection_key,run_id FROM qualification.file_profile_collection_pages WHERE namespace=$1 AND slice=$2 AND run_id<$3 ORDER BY run_id,collection_key LIMIT 64)
 UNION ALL (SELECT collection_key,run_id FROM qualification.file_profile_collection_pages WHERE namespace=$1 AND slice=$2 AND run_id>$3 ORDER BY run_id,collection_key LIMIT 64)) candidates ORDER BY run_id,collection_key LIMIT 64) old
 WHERE p.namespace=$1 AND p.slice=$2 AND p.run_id=old.run_id AND p.collection_key=old.collection_key
 AND EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$4)
 AND EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2 AND generation=$5 AND status='pending')`, a.Namespace, a.Slice, a.Reader, a.Token, a.Generation)
	if e != nil {
		return false, e
	}
	n, e := r.RowsAffected()
	if e != nil || n > 0 {
		return n > 0, e
	}
	r, e = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_profile_collection_spans p USING
	 (SELECT * FROM ((SELECT after_key,run_id FROM qualification.file_profile_collection_spans WHERE namespace=$1 AND slice=$2 AND run_id<$3 ORDER BY run_id,after_key LIMIT 64)
 UNION ALL (SELECT after_key,run_id FROM qualification.file_profile_collection_spans WHERE namespace=$1 AND slice=$2 AND run_id>$3 ORDER BY run_id,after_key LIMIT 64)) candidates ORDER BY run_id,after_key LIMIT 64) old
 WHERE p.namespace=$1 AND p.slice=$2 AND p.run_id=old.run_id AND p.after_key=old.after_key
 AND EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$4)
 AND EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2 AND generation=$5 AND status='pending')`, a.Namespace, a.Slice, a.Reader, a.Token, a.Generation)
	if e != nil {
		return false, e
	}
	n, e = r.RowsAffected()
	return n > 0, e
}

func decodeCollectionContribution(a *profileAttempt, key, col string, b []byte, unit bool) (*jsonprofile.Evidence, error) {
	if len(b) > maxSliceEvidenceBytes {
		return nil, jsonprofile.ErrEvidence
	}
	ev, e := jsonprofile.DecodeEvidence(b)
	if e != nil {
		return nil, e
	}
	s := ev.Summary()
	snapshot := fmt.Sprintf("%s@%d", a.Namespace, a.Source.RawSnapshot)
	if unit {
		snapshot = "unit:" + key
	}
	if !ev.IsLeaf() || ev.Partition() != a.Prefix || s.Source.TenantID != a.Tenant || s.Source.CollectionID != col || s.Source.Slice != a.Slice || s.Source.Snapshot != snapshot || s.Limits != profileLimits() {
		return nil, jsonprofile.ErrEvidence
	}
	return ev, nil
}

// One admitted physical unit, bounded page map, transactional EOF marker.
// If a process dies mid-file, rollback discards its contributions and that
// bounded file is replayed. Completed file units survive process restart.
func (p *Plane) storePagedUnit(ctx context.Context, a *profileAttempt, meta table.Metadata, t table.FileScanTask, key string, legacy []byte, hooks profileHooks) (profileUnitMeasurement, error) {
	var cost profileUnitMeasurement
	tx, e := p.DB.BeginTx(ctx, nil)
	if e != nil {
		return cost, e
	}
	defer tx.Rollback()
	_, e = tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_unit_collections WHERE namespace=$1 AND slice=$2 AND unit_key=$3`, a.Namespace, a.Slice, key)
	if e != nil {
		return cost, e
	}
	count := int64(0)
	sink := func(batch map[string]*jsonprofile.Evidence) error {
		if len(batch) > 32 {
			return jsonprofile.ErrEvidence
		}
		var cols []string
		for col := range batch {
			cols = append(cols, col)
		}
		sort.Strings(cols)
		for _, col := range cols {
			ck := catalogHash(a.Tenant, col)
			var old []byte
			var prior *jsonprofile.Evidence
			err := tx.QueryRowContext(ctx, `SELECT evidence FROM qualification.file_profile_unit_collections WHERE namespace=$1 AND slice=$2 AND unit_key=$3 AND collection_key=$4`, a.Namespace, a.Slice, key, ck).Scan(&old)
			if errors.Is(err, sql.ErrNoRows) {
				count++
			} else if err != nil {
				return err
			} else {
				prior, err = decodeCollectionContribution(a, key, col, old, true)
				if err != nil {
					return err
				}
			}
			merged, err := jsonprofile.AppendLeafPage(prior, batch[col])
			if err != nil {
				return err
			}
			b, err := merged.EncodePrivate()
			if err != nil {
				return err
			}
			if len(b) > maxSliceEvidenceBytes {
				return jsonprofile.ErrEvidence
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_unit_collections VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(namespace,slice,unit_key,collection_key) DO UPDATE SET evidence=EXCLUDED.evidence`, a.Namespace, a.Slice, key, ck, col, b)
			if err != nil {
				return err
			}
			cost.CheckpointBytes += len(b)
		}
		if hooks.UnitPageStaged != nil {
			hooks.UnitPageStaged(a)
		}
		return nil
	}
	if legacy != nil {
		states, err := decodeProfileUnit(a, key, legacy)
		if err != nil {
			return cost, err
		}
		batch := map[string]*jsonprofile.Evidence{}
		for _, ev := range states {
			batch[ev.Summary().Source.CollectionID] = ev
		}
		if e = sink(batch); e != nil {
			return cost, e
		}
		cost.CacheHits = 1
	} else {
		var measured profileUnitMeasurement
		_, measured, e = p.readProfileUnitPages(ctx, a, meta, t, key, hooks, sink)
		if e != nil {
			return cost, e
		}
		measured.CheckpointBytes = cost.CheckpointBytes
		cost = measured
	}
	if e = profilePageFence(ctx, tx, a); e != nil {
		return cost, e
	}
	b, _ := json.Marshal(pagedUnit{"profile-unit-collections-v1", key, count})
	_, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_units VALUES($1,$2,$3,$4) ON CONFLICT(namespace,slice,unit_key) DO UPDATE SET evidence=EXCLUDED.evidence`, a.Namespace, a.Slice, key, b)
	if e != nil {
		return cost, e
	}
	return cost, tx.Commit()
}

// At most 33 keys per admitted file (<=8), then a bounded union. No global
// DISTINCT/sort over every collection or all-evidence decode for each page.
const profileCollectionKeysSQL = `SELECT DISTINCT p.collection_key FROM unnest($3::text[]) u(key) CROSS JOIN LATERAL
 (SELECT collection_key FROM qualification.file_profile_unit_collections WHERE namespace=$1 AND slice=$2 AND unit_key=u.key AND collection_key>$4 ORDER BY collection_key LIMIT 33) p ORDER BY p.collection_key LIMIT 33`

func (p *Plane) nativePagedProfileStep(ctx context.Context, a *profileAttempt, hooks profileHooks, cache *nativeProfilePlanCache) (bool, error) {
	plan, e := p.nativeProfilePlan(ctx, a, hooks, cache)
	if e != nil {
		return true, p.profileFinish(ctx, a, nil, e.Error())
	}
	keys := make([]string, len(plan.tasks))
	for i, t := range plan.tasks {
		keys[i] = profileUnitKey(a, t)
	}
	_, e = p.DB.ExecContext(ctx, `DELETE FROM qualification.file_profile_units WHERE namespace=$1 AND slice=$2 AND NOT(unit_key=ANY($3::text[])) AND EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$4)`, a.Namespace, a.Slice, keys, a.Token)
	if e != nil {
		return false, e
	}
	for i, t := range plan.tasks {
		var b []byte
		e = p.DB.QueryRowContext(ctx, `SELECT evidence FROM qualification.file_profile_units WHERE namespace=$1 AND slice=$2 AND unit_key=$3`, a.Namespace, a.Slice, keys[i]).Scan(&b)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return false, e
		}
		if e == nil && isPagedUnit(b) {
			if _, e = decodePagedUnit(keys[i], b); e != nil {
				return true, p.profileFinish(ctx, a, nil, "invalid paged unit marker")
			}
			continue
		}
		cost, err := p.storePagedUnit(ctx, a, plan.meta, t, keys[i], b, hooks)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return true, nil
			}
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return true, p.profileFinish(ctx, a, nil, err.Error())
		}
		if hooks.UnitMeasured != nil {
			hooks.UnitMeasured(cost)
		}
		if hooks.UnitCommitted != nil {
			hooks.UnitCommitted(a)
		}
		return true, nil // one physical file or bounded legacy conversion per turn
	}
	worked, err := p.mergeProfileCollectionPage(ctx, a, keys, hooks)
	if errors.Is(err, jsonprofile.ErrEvidence) {
		return true, p.profileFinish(ctx, a, nil, "invalid paged collection evidence")
	}
	return worked, err
}

func (p *Plane) mergeProfileCollectionPage(ctx context.Context, a *profileAttempt, units []string, hooks profileHooks) (bool, error) {
	tx, e := p.DB.BeginTx(ctx, nil)
	if e != nil {
		return false, e
	}
	defer tx.Rollback()
	if e = profilePageFence(ctx, tx, a); e != nil {
		if errors.Is(e, sql.ErrNoRows) {
			return true, nil
		}
		return false, e
	}
	var after string
	var count int64
	var complete, done bool
	var countsJSON []byte
	e = tx.QueryRowContext(ctx, `SELECT collection_after,collection_count,collection_complete,collection_done,collection_unit_counts FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$2 FOR UPDATE`, a.Namespace, a.Token).Scan(&after, &count, &complete, &done, &countsJSON)
	if e != nil {
		return false, e
	}
	if !done {
		unitCounts := map[string]int64{}
		if json.Unmarshal(countsJSON, &unitCounts) != nil || len(unitCounts) > 8 {
			return false, jsonprofile.ErrEvidence
		}
		pageAfter := after
		rows, err := tx.QueryContext(ctx, profileCollectionKeysSQL, a.Namespace, a.Slice, units, after)
		if err != nil {
			return false, err
		}
		var keys []string
		for rows.Next() {
			var k string
			if err = rows.Scan(&k); err != nil {
				break
			}
			keys = append(keys, k)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return false, err
		}
		done = len(keys) <= 32
		if len(keys) > 32 {
			keys = keys[:32]
		}
		span := collectionSpan{Keys: keys, EOF: done}
		for _, key := range keys {
			rows, err := tx.QueryContext(ctx, `SELECT unit_key,collection,evidence FROM qualification.file_profile_unit_collections WHERE namespace=$1 AND slice=$2 AND unit_key=ANY($3::text[]) AND collection_key=$4 ORDER BY unit_key`, a.Namespace, a.Slice, units, key)
			if err != nil {
				return false, err
			}
			var states []*jsonprofile.Evidence
			col := ""
			for rows.Next() {
				var unit, c string
				var b []byte
				if err = rows.Scan(&unit, &c, &b); err != nil {
					break
				}
				if catalogHash(a.Tenant, c) != key || (col != "" && col != c) {
					err = jsonprofile.ErrEvidence
					break
				}
				col = c
				var ev *jsonprofile.Evidence
				ev, err = decodeCollectionContribution(a, unit, c, b, true)
				if err != nil {
					break
				}
				states = append(states, ev)
				unitCounts[unit]++
			}
			if err == nil {
				err = rows.Err()
			}
			rows.Close()
			if err != nil {
				return false, err
			}
			if len(states) == 0 || len(states) > 8 {
				return false, jsonprofile.ErrEvidence
			}
			ev, err := jsonprofile.MergeLeafSources(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: a.Tenant, CollectionID: col}, Slice: a.Slice, Snapshot: fmt.Sprintf("%s@%d", a.Namespace, a.Source.RawSnapshot)}, a.Prefix, states)
			if err != nil {
				return false, err
			}
			b, err := ev.EncodePrivate()
			if err != nil {
				return false, err
			}
			if len(b) > maxSliceEvidenceBytes {
				return false, jsonprofile.ErrEvidence
			}
			span.Digests = append(span.Digests, catalogHash(string(b)))
			_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_collection_pages VALUES($1,$2,$3,$4,$5,$6)`, a.Namespace, a.Slice, a.Reader, key, col, b)
			if err != nil {
				return false, err
			}
			count++
			complete = complete && ev.Summary().Complete
			after = key
		}
		if done {
			for _, key := range units {
				var b []byte
				if e = tx.QueryRowContext(ctx, `SELECT evidence FROM qualification.file_profile_units WHERE namespace=$1 AND slice=$2 AND unit_key=$3`, a.Namespace, a.Slice, key).Scan(&b); e != nil {
					return false, e
				}
				m, err := decodePagedUnit(key, b)
				if err != nil || m.Count != unitCounts[key] {
					return false, jsonprofile.ErrEvidence
				}
			}
		}
		proof, _ := json.Marshal(span)
		if _, e = tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_collection_spans VALUES($1,$2,$3,$4,$5)`, a.Namespace, a.Slice, a.Reader, pageAfter, proof); e != nil {
			return false, e
		}
		countsJSON, _ = json.Marshal(unitCounts)
		_, e = tx.ExecContext(ctx, `UPDATE qualification.file_profile_attempts SET collection_after=$3,collection_count=$4,collection_complete=$5,collection_done=$6,collection_unit_counts=$7 WHERE namespace=$1 AND token=$2`, a.Namespace, a.Token, after, count, complete, done, countsJSON)
		if e != nil {
			return false, e
		}
	}
	if e = tx.Commit(); e != nil {
		return false, e
	}
	if hooks.CollectionPageCommitted != nil {
		hooks.CollectionPageCommitted(a)
	}
	if !done {
		return true, nil
	}
	s := &SliceProfile{Version: "slice-profile-paged-v1", Slice: a.Slice, Generation: a.Generation, RawSnapshot: a.Source.RawSnapshot, RouteVersion: a.Source.RouteVersion, Complete: complete, Collections: []jsonprofile.Summary{}, CollectionPages: a.Reader, CollectionCount: count}
	s.mergeState = []byte(catalogHash("slice-profile-paged-v1", a.Namespace, a.Tenant, a.Prefix, s.CollectionPages, fmt.Sprint(s.Generation), fmt.Sprint(s.RawSnapshot), fmt.Sprint(s.RouteVersion), fmt.Sprint(s.CollectionCount), fmt.Sprint(s.Complete)))
	if hooks.Measured != nil {
		hooks.Measured(profilePageMeasurement{EOF: true})
	}
	return true, p.profileFinish(ctx, a, s, "")
}

// Called in the catalog reader's repeatable-read transaction, alongside the
// completion manifest, so concurrent replacement/cleanup cannot mix generations.
func readPagedCollection(ctx context.Context, tx *sql.Tx, ns, tenant, prefix, col string, s *SliceProfile, private []byte) (*jsonprofile.Evidence, error) {
	a := &profileAttempt{Namespace: ns, Tenant: tenant, Prefix: prefix, Slice: s.Slice, Reader: s.CollectionPages, Generation: s.Generation, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: s.RawSnapshot}, RouteVersion: s.RouteVersion}}
	s.mergeState = private
	if e := validatePagedProfile(a, s); e != nil {
		return nil, e
	}
	ck := catalogHash(tenant, col)
	var after string
	var proof []byte
	if e := tx.QueryRowContext(ctx, `SELECT after_key,proof FROM qualification.file_profile_collection_spans WHERE namespace=$1 AND slice=$2 AND run_id=$3 AND after_key<$4 ORDER BY after_key DESC LIMIT 1`, ns, s.Slice, s.CollectionPages, ck).Scan(&after, &proof); e != nil {
		return nil, jsonprofile.ErrEvidence
	}
	var span collectionSpan
	if len(proof) > 16384 || json.Unmarshal(proof, &span) != nil || len(span.Keys) > 32 || len(span.Digests) != len(span.Keys) || (len(span.Keys) == 0 && !span.EOF) {
		return nil, jsonprofile.ErrEvidence
	}
	last := after
	expected := ""
	for i, key := range span.Keys {
		if key <= last || len(key) != 64 || len(span.Digests[i]) != 64 {
			return nil, jsonprofile.ErrEvidence
		}
		last = key
		if key == ck {
			expected = span.Digests[i]
		}
	}
	if ck > last && !span.EOF {
		return nil, jsonprofile.ErrEvidence
	}
	if expected == "" {
		if !s.Complete {
			return nil, jsonprofile.ErrEvidence
		}
		p, e := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, Slice: s.Slice, Snapshot: fmt.Sprintf("%s@%d", ns, s.RawSnapshot)}, profileLimits())
		if e != nil {
			return nil, e
		}
		return p.Evidence(prefix)
	}
	var full string
	var b []byte
	e := tx.QueryRowContext(ctx, `SELECT collection,evidence FROM qualification.file_profile_collection_pages WHERE namespace=$1 AND slice=$2 AND run_id=$3 AND collection_key=$4`, ns, s.Slice, s.CollectionPages, catalogHash(tenant, col)).Scan(&full, &b)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, jsonprofile.ErrEvidence
	}
	if e != nil {
		return nil, e
	}
	if full != col || catalogHash(string(b)) != expected {
		return nil, jsonprofile.ErrEvidence
	}
	return decodeCollectionContribution(a, "", col, b, false)
}
