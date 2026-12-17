package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
)

const trinoAdmissionPageRows = 128
const trinoAdmissionPageBytes = 1 << 20
const trinoAdmissionEntryBytes = 65536

// Admission is control metadata, not another analytics pipeline. The scope
// handoff binds the sealed set without rebuilding a tenant-sized input slice.
const trinoSummaryAdmissionDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_admissions (
 namespace TEXT NOT NULL,id TEXT NOT NULL,tenant TEXT NOT NULL,catalog_name TEXT NOT NULL,schema_name TEXT NOT NULL,
 source_epoch BIGINT NOT NULL,expected BIGINT NOT NULL CHECK(expected>=0),
 captured BIGINT NOT NULL DEFAULT 0 CHECK(captured>=0 AND captured<=expected),
 cleaned BIGINT NOT NULL DEFAULT 0 CHECK(cleaned>=0 AND cleaned<=captured),
 source_root TEXT NOT NULL,input_root TEXT NOT NULL,last_scope TEXT NOT NULL DEFAULT '',
 digest_key TEXT NOT NULL DEFAULT '',state TEXT NOT NULL CHECK(state IN ('capturing','sealed','abandoning','abandoned')),
 PRIMARY KEY(namespace,id)
);
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_admission_entries (
 namespace TEXT NOT NULL,admission TEXT NOT NULL,ordinal BIGINT NOT NULL CHECK(ordinal>0),
 collection_hash TEXT NOT NULL,definition BYTEA NOT NULL CHECK(octet_length(definition)<=65536),checksum TEXT NOT NULL,
 pin_token TEXT,pin_execution TEXT,CHECK((pin_token IS NULL)=(pin_execution IS NULL)),
 PRIMARY KEY(namespace,admission,ordinal),UNIQUE(namespace,admission,collection_hash),
 FOREIGN KEY(namespace,admission) REFERENCES lake_admission.trino_summary_admissions(namespace,id),
 FOREIGN KEY(namespace,pin_token,pin_execution) REFERENCES lake_admission.field_value_uses(namespace,token,execution)
);
CREATE INDEX IF NOT EXISTS trino_summary_admission_pin
 ON lake_admission.trino_summary_admission_entries(namespace,pin_token,pin_execution) WHERE pin_token IS NOT NULL;
CREATE INDEX IF NOT EXISTS trino_summary_admission_scope_scan
 ON lake_admission.collections(namespace,tenant,scope);
ALTER TABLE lake_admission.trino_summary_admissions DROP CONSTRAINT IF EXISTS trino_summary_admissions_state_check;
ALTER TABLE lake_admission.trino_summary_admissions ADD CONSTRAINT trino_summary_admissions_state_check
 CHECK(state IN ('capturing','sealed','executing','published','retiring','retired','abandoning','abandoned'));
CREATE INDEX IF NOT EXISTS trino_summary_source_release_pending
 ON lake_admission.trino_summary_admissions(namespace,id) WHERE state='published' AND cleaned<captured;
`

type TrinoSummaryAdmission struct {
	ID, Tenant, Catalog, Schema, State          string
	SourceEpoch, Expected, Captured, Cleaned    int64
	SourceRoot, InputRoot, LastScope, DigestKey string
}

// Each entry carries only one collection and one protected physical cut.
// MetadataLocation is for recovery; it does not participate in logical identity.
type TrinoSummaryAdmissionEntry struct {
	Source           fieldvalue.CountSummarySource
	Input            trino.SummarySource
	MetadataLocation string
}

func trinoAdmissionSeed() string { return hashString("trino-summary-admission-v1") }

func (a *Admission) trinoSummaryAdmission(ctx context.Context, q countSourceRowQuery, id, lock string) (out TrinoSummaryAdmission, err error) {
	out.ID = id
	err = q.QueryRowContext(ctx, `SELECT tenant,catalog_name,schema_name,state,source_epoch,expected,captured,cleaned,source_root,input_root,last_scope,digest_key
 FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2 `+lock, a.namespace, id).Scan(
		&out.Tenant, &out.Catalog, &out.Schema, &out.State, &out.SourceEpoch, &out.Expected, &out.Captured, &out.Cleaned, &out.SourceRoot, &out.InputRoot, &out.LastScope, &out.DigestKey)
	return out, err
}

func (a *Admission) TrinoSummaryAdmission(ctx context.Context, id string) (TrinoSummaryAdmission, error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) {
		return TrinoSummaryAdmission{}, ErrEvidence
	}
	return a.trinoSummaryAdmission(ctx, a.control, id, "")
}

// BeginTrinoSummaryAdmission freezes the existing complete occurrence-source
// population's revision and count, not a caller-selected subset. No catalog IO
// or corpus IO occurs under a control transaction. Same-request retries return
// the original identity, including after source change, for explicit cleanup.
func (a *Admission) BeginTrinoSummaryAdmission(ctx context.Context, tenant, catalog, schema, request string) (out TrinoSummaryAdmission, err error) {
	if a == nil || a.control == nil || fieldValueScope(fieldvalue.Scope{Tenant: tenant, Collection: "admission"}).Validate() != nil || request == "" || len(request) > 128 || !identifier.MatchString(catalog) || !identifier.MatchString(schema) {
		return out, ErrEvidence
	}
	wire, _ := json.Marshal([]string{"trino-summary-admission-v1", a.namespace, tenant, catalog, schema, request})
	id := hashString(string(wire))
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "trino-admission/"+a.namespace+"/"+id); err != nil {
		return out, err
	}
	if out, err = a.trinoSummaryAdmission(ctx, tx, id, ""); err == nil {
		return out, tx.Commit()
	} else if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_source_epochs(namespace,tenant) VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, tenant); err != nil {
		return out, err
	}
	epoch, err := a.countSourceEpoch(ctx, tx, tenant, "FOR SHARE")
	if err != nil {
		return out, err
	}
	var expected int64
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
 WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete' AND w.derived_table_uuid IS NOT NULL AND w.derived_snapshot IS NOT NULL`, a.namespace, tenant).Scan(&expected); err != nil {
		return out, err
	}
	out = TrinoSummaryAdmission{ID: id, Tenant: tenant, Catalog: catalog, Schema: schema, SourceEpoch: epoch, Expected: expected, SourceRoot: fieldvalue.CountSummaryScopeSourceSeed(), InputRoot: trinoAdmissionSeed(), State: "capturing"}
	if expected == 0 {
		out.State = "sealed"
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_admissions(namespace,id,tenant,catalog_name,schema_name,source_epoch,expected,source_root,input_root,state) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, a.namespace, id, tenant, catalog, schema, epoch, expected, out.SourceRoot, out.InputRoot, out.State)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func trinoAdmissionEntry(cut FieldValueCut, catalog, schema string) TrinoSummaryAdmissionEntry {
	return TrinoSummaryAdmissionEntry{Source: fieldvalue.CountSummarySource{Coverage: cut.Coverage, ContentRevision: cut.contentRevision, Occurrences: fieldvalue.SourceCut{TableUUID: cut.Snapshot.TableUUID, Snapshot: fmtSnapshot(cut.Snapshot.SnapshotID)}}, Input: trino.SummarySource{Table: trino.TableName{Catalog: catalog, Schema: schema, Table: cut.Table}, SnapshotID: cut.Snapshot.SnapshotID, Collection: cut.Coverage.Collection}, MetadataLocation: cut.Snapshot.MetadataLocation}
}

func trinoAdmissionIdentity(e TrinoSummaryAdmissionEntry) string {
	wire, _ := json.Marshal([]any{e.Source, e.Input})
	return hashString(string(wire))
}

// AppendTrinoSummaryAdmission atomically protects at most 128 sources / 1 MiB.
// Inputs are ascending by scopeKey, not by potentially long collection names.
// The source root is versioned for this ordering; it is NOT a v2 source-set root.
// after is the durable count previously observed. Replay compares immutable
// source+input identity, not expiring capture tokens or a moving metadata URL.
func (a *Admission) AppendTrinoSummaryAdmission(ctx context.Context, id string, after int64, cuts []FieldValueCut) (out TrinoSummaryAdmission, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) || after < 0 || len(cuts) == 0 || len(cuts) > trinoAdmissionPageRows {
		return out, ErrEvidence
	}
	for _, cut := range cuts {
		if !cut.Valid() || cut.Snapshot.SnapshotID <= 0 || cut.owner != a || cut.Coverage.Namespace != a.namespace || fieldValueScope(cut.Coverage.Scope).Validate() != nil {
			return out, ErrEvidence
		}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	out, err = a.trinoSummaryAdmission(ctx, tx, id, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	if out.State != "capturing" && out.State != "sealed" {
		return out, ErrConflict
	}
	entries := make([]TrinoSummaryAdmissionEntry, len(cuts))
	wires := make([][]byte, len(cuts))
	size := 0
	last := ""
	for i, cut := range cuts {
		e := trinoAdmissionEntry(cut, out.Catalog, out.Schema)
		key := scopeKey(fieldValueScope(e.Source.Coverage.Scope))
		if e.Source.Coverage.Tenant != out.Tenant || key <= last {
			return out, ErrEvidence
		}
		last = key
		w, eerr := json.Marshal(e)
		if eerr != nil {
			return out, eerr
		}
		if len(w) > trinoAdmissionEntryBytes || len(w) > trinoAdmissionPageBytes-size {
			return out, ErrQueryBudget
		}
		size += len(w)
		entries[i], wires[i] = e, w
	}
	if after < out.Captured {
		if int64(len(cuts)) > out.Captured-after {
			return out, ErrConflict
		}
		for i, e := range entries {
			stored, eerr := a.trinoAdmissionEntryAt(ctx, tx, id, after+int64(i)+1)
			if eerr != nil {
				return out, eerr
			}
			if trinoAdmissionIdentity(stored) != trinoAdmissionIdentity(e) {
				return out, ErrConflict
			}
		}
		return out, tx.Commit()
	}
	if out.State != "capturing" || after != out.Captured || int64(len(cuts)) > out.Expected-out.Captured || scopeKey(fieldValueScope(entries[0].Source.Coverage.Scope)) <= out.LastScope {
		return out, ErrConflict
	}
	// Physical locks precede the source epoch, matching source publication.
	shards := make(map[string]string)
	for _, cut := range cuts {
		if uuid, ok := shards[cut.Table]; ok && uuid != cut.Snapshot.TableUUID {
			return out, ErrConflict
		}
		shards[cut.Table] = cut.Snapshot.TableUUID
	}
	names := make([]string, 0, len(shards))
	for name := range shards {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		var state, uuid string
		if err = tx.QueryRowContext(ctx, `SELECT reclaim_state,table_uuid FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2 FOR UPDATE`, a.namespace, name).Scan(&state, &uuid); err != nil {
			return out, err
		}
		if (state != "idle" && state != "compacting" && state != "expiring") || uuid != shards[name] {
			return out, ErrConflict
		}
		if state == "expiring" {
			for _, cut := range cuts {
				if cut.Table == name {
					if err = a.checkReclaimRead(ctx, tx, name, uuid, fmtSnapshot(cut.Snapshot.SnapshotID)); err != nil {
						return out, err
					}
				}
			}
		}
	}
	epoch, err := a.countSourceEpoch(ctx, tx, out.Tenant, "FOR SHARE")
	if err != nil {
		return out, err
	}
	if epoch != out.SourceEpoch {
		return out, ErrConflict
	}
	for i, e := range entries {
		c := e.Source.Coverage
		if out.DigestKey != "" && out.DigestKey != c.DigestKeyID {
			return out, ErrEvidence
		}
		var matches bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
 WHERE w.namespace=$1 AND c.tenant=$2 AND md5(c.collection)=md5($3) AND c.collection=$3 AND w.coverage_status='complete'
 AND w.source_table_uuid=$4 AND w.source_snapshot=$5 AND COALESCE(w.schema_snapshot_id,0)=$15 AND w.expected_records=$6 AND w.indexed_records=$7 AND w.extraction_version=$8 AND w.normalization_version=$9 AND w.digest_key_id=$10 AND w.derived_table_name=$11 AND w.derived_table_uuid=$12 AND ((w.derived_content_revision=$14 AND $14<>'') OR (COALESCE(w.derived_content_revision,'')='' AND $14='' AND w.derived_snapshot=$13)))`, a.namespace, c.Tenant, c.Collection, c.Source.TableUUID, c.Source.Snapshot, c.ExpectedRecords, c.IndexedRecords, c.Extraction, c.Normalization, c.DigestKeyID, e.Input.Table.Table, e.Source.Occurrences.TableUUID, e.Source.Occurrences.Snapshot, e.Source.ContentRevision, c.Source.SchemaSnapshotID).Scan(&matches); err != nil {
			return out, err
		}
		if !matches {
			return out, ErrConflict
		}
		cut := cuts[i]
		var token string
		if err = tx.QueryRowContext(ctx, `SELECT token FROM lake_admission.field_value_pins WHERE namespace=$1 AND token=$2 AND scope=$3 AND table_name=$4 AND table_uuid=$5 AND snapshot=$6 AND metadata_location=$7 AND until_at>clock_timestamp() FOR UPDATE`, a.namespace, cut.token, scopeKey(fieldValueScope(c.Scope)), cut.Table, cut.Snapshot.TableUUID, fmtSnapshot(cut.Snapshot.SnapshotID), cut.Snapshot.MetadataLocation).Scan(&token); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				err = ErrQueryCut
			}
			return out, err
		}
		execution := "trino-admission-" + id
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_uses(namespace,token,execution) VALUES($1,$2,$3)`, a.namespace, token, execution); err != nil {
			return out, err
		}
		out.Captured++
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_admission_entries(namespace,admission,ordinal,collection_hash,definition,checksum,pin_token,pin_execution) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, a.namespace, id, out.Captured, hashString(c.Collection), wires[i], hashString(string(wires[i])), token, execution); err != nil {
			return out, err
		}
		proof, proofErr := fieldvalue.CountSummarySourceProof([]fieldvalue.CountSummarySource{e.Source})
		err = proofErr
		if err != nil {
			return out, err
		}
		out.SourceRoot = hashString(out.SourceRoot + "\x00" + proof)
		out.InputRoot = hashString(out.InputRoot + "\x00" + trinoAdmissionIdentity(e))
		out.LastScope = scopeKey(fieldValueScope(c.Scope))
		out.DigestKey = c.DigestKeyID
	}
	if out.Captured == out.Expected {
		out.State = "sealed"
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET captured=$3,source_root=$4,input_root=$5,last_scope=$6,digest_key=$7,state=$8 WHERE namespace=$1 AND id=$2`, a.namespace, id, out.Captured, out.SourceRoot, out.InputRoot, out.LastScope, out.DigestKey, out.State); err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func decodeTrinoAdmissionEntry(wire []byte, checksum string) (out TrinoSummaryAdmissionEntry, err error) {
	if len(wire) > trinoAdmissionEntryBytes || hashString(string(wire)) != checksum || json.Unmarshal(wire, &out) != nil || !out.Source.Valid() || out.Input.SnapshotID <= 0 || out.Input.Collection != out.Source.Coverage.Collection || fmtSnapshot(out.Input.SnapshotID) != out.Source.Occurrences.Snapshot {
		return out, ErrEvidence
	}
	return out, nil
}

func (a *Admission) trinoAdmissionEntryAt(ctx context.Context, q countSourceRowQuery, id string, ordinal int64) (TrinoSummaryAdmissionEntry, error) {
	var wire []byte
	var checksum string
	if err := q.QueryRowContext(ctx, `SELECT definition,checksum FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND ordinal=$3`, a.namespace, id, ordinal).Scan(&wire, &checksum); err != nil {
		return TrinoSummaryAdmissionEntry{}, err
	}
	return decodeTrinoAdmissionEntry(wire, checksum)
}

// TrinoSummaryAdmissionPage has a byte bound as well as a row bound. Returning
// fewer than limit rows does NOT mean end-of-set; advance by the returned count.
func (a *Admission) TrinoSummaryAdmissionPage(ctx context.Context, id string, after int64, limit int) ([]TrinoSummaryAdmissionEntry, error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) || after < 0 || limit < 1 || limit > trinoAdmissionPageRows {
		return nil, ErrEvidence
	}
	rows, err := a.control.QueryContext(ctx, `SELECT ordinal,definition,checksum FROM (
 SELECT *,sum(octet_length(definition)) OVER(ORDER BY ordinal) page_bytes FROM (
 SELECT ordinal,definition,checksum FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND ordinal>$3 ORDER BY ordinal LIMIT $4
 ) candidates) bounded WHERE page_bytes<=$5 ORDER BY ordinal`, a.namespace, id, after, limit, trinoAdmissionPageBytes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TrinoSummaryAdmissionEntry
	size := 0
	for rows.Next() {
		var ordinal int64
		var wire []byte
		var checksum string
		if err = rows.Scan(&ordinal, &wire, &checksum); err != nil {
			return nil, err
		}
		if ordinal != after+int64(len(out))+1 {
			return nil, ErrEvidence
		}
		entry, e := decodeTrinoAdmissionEntry(wire, checksum)
		if e != nil {
			return nil, e
		}
		if len(wire) > trinoAdmissionPageBytes-size {
			break
		}
		size += len(wire)
		out = append(out, entry)
	}
	return out, rows.Err()
}

// AdvanceTrinoSummaryAdmission captures the next bounded page without callers
// supplying collection names. Catalog loads happen outside transactions; each
// successfully admitted cut has a durable use before its short capture expires.
func (a *Admission) AdvanceTrinoSummaryAdmission(ctx context.Context, id string, load LoadTableSnapshot, limit int) (TrinoSummaryAdmission, error) {
	s, err := a.TrinoSummaryAdmission(ctx, id)
	if err != nil {
		return s, err
	}
	if load == nil || limit < 1 || limit > trinoAdmissionPageRows {
		return s, ErrEvidence
	}
	if s.State == "sealed" {
		return s, nil
	}
	if s.State != "capturing" {
		return s, ErrConflict
	}
	rows, err := a.control.QueryContext(ctx, `SELECT CASE WHEN octet_length(collection)>$6 THEN NULL ELSE collection END FROM (SELECT *,sum(octet_length(collection)) OVER(ORDER BY scope) page_bytes,row_number() OVER(ORDER BY scope) position FROM (
 SELECT c.collection,c.scope FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
 WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete' AND w.derived_table_uuid IS NOT NULL AND w.derived_snapshot IS NOT NULL
 AND c.scope>$3 ORDER BY c.scope LIMIT $4) candidates) bounded WHERE page_bytes<=$5 OR position=1 ORDER BY scope`, a.namespace, s.Tenant, s.LastScope, limit, trinoAdmissionPageBytes, trinoAdmissionEntryBytes)
	if err != nil {
		return s, err
	}
	var scopes []string
	size := 0
	for rows.Next() {
		var name sql.NullString
		if err = rows.Scan(&name); err != nil {
			rows.Close()
			return s, err
		}
		if !name.Valid {
			rows.Close()
			return s, ErrQueryBudget
		}
		scope := name.String
		if len(scope) > trinoAdmissionPageBytes-size {
			break
		}
		size += len(scope)
		scopes = append(scopes, scope)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return s, err
	}
	if len(scopes) == 0 {
		return s, ErrConflict
	}
	var cuts []FieldValueCut
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, cut := range cuts {
			_ = a.ReleaseFieldValueCut(cleanup, cut)
		}
	}()
	size = 0
	// One metadata load per physical table per bounded page. Capture still pins
	// each collection's exact published snapshot before consulting this cache.
	heads := make(map[string]TableSnapshot)
	cachedLoad := func(ctx context.Context, table string) (TableSnapshot, error) {
		if head, ok := heads[table]; ok {
			return head, nil
		}
		head, e := load(ctx, table)
		if e == nil {
			heads[table] = head
		}
		return head, e
	}
	for _, scope := range scopes {
		cut, e := a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: s.Tenant, Namespace: a.namespace, Collection: scope}, cachedLoad)
		if e != nil {
			return s, e
		}
		cuts = append(cuts, cut)
		wire, _ := json.Marshal(trinoAdmissionEntry(cut, s.Catalog, s.Schema))
		if len(wire) > trinoAdmissionEntryBytes {
			return s, ErrQueryBudget
		}
		if len(wire) > trinoAdmissionPageBytes-size {
			return a.AppendTrinoSummaryAdmission(ctx, id, s.Captured, cuts[:len(cuts)-1])
		}
		size += len(wire)
	}
	return a.AppendTrinoSummaryAdmission(ctx, id, s.Captured, cuts)
}

// AbandonTrinoSummaryAdmission releases at most limit holds per call. This is
// pre-execution admission only. The scope-job handoff atomically marks the header
// executing, making this operation ineligible before any engine work is possible.
func (a *Admission) AbandonTrinoSummaryAdmission(ctx context.Context, id string, limit int) (out TrinoSummaryAdmission, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) || limit < 1 || limit > trinoAdmissionPageRows {
		return out, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	out, err = a.trinoSummaryAdmission(ctx, tx, id, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	if out.State == "abandoned" {
		return out, tx.Commit()
	}
	if out.State != "capturing" && out.State != "sealed" && out.State != "abandoning" {
		return out, ErrConflict
	}
	out.State = "abandoning"
	end := min(out.Captured, out.Cleaned+int64(limit))
	for ordinal := out.Cleaned + 1; ordinal <= end; ordinal++ {
		var token, execution string
		if err = tx.QueryRowContext(ctx, `SELECT pin_token,pin_execution FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND ordinal=$3 FOR UPDATE`, a.namespace, id, ordinal).Scan(&token, &execution); err != nil {
			return out, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admission_entries SET pin_token=NULL,pin_execution=NULL WHERE namespace=$1 AND admission=$2 AND ordinal=$3`, a.namespace, id, ordinal); err != nil {
			return out, err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_uses WHERE namespace=$1 AND token=$2 AND execution=$3`, a.namespace, token, execution); err != nil {
			return out, err
		}
		out.Cleaned = ordinal
	}
	if out.Cleaned == out.Captured {
		out.State = "abandoned"
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET cleaned=$3,state=$4 WHERE namespace=$1 AND id=$2`, a.namespace, id, out.Cleaned, out.State); err != nil {
		return out, err
	}
	return out, tx.Commit()
}
