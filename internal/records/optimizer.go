package records

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Small exact membership summaries, not row indexes or new archive layouts.
// Bounds are global as well as per tenant to limit workload-driven amplification.
const optimizerMaxSummaries = 256
const optimizerMaxBuildBytes = 8 * 1024 * 1024
const optimizerMaxArrayElements = 100000

type OptimizerConfig struct {
	Enabled    bool
	MinQueries int
	MinAge     time.Duration
}
type OptimizerStatus struct {
	Enabled          bool   `json:"enabled"`
	TrackedFields    int64  `json:"tracked_fields"`
	Summaries        int64  `json:"summaries"`
	UsableSummaries  int64  `json:"usable_summaries"`
	ArraySummaries   int64  `json:"array_summaries"`
	NumericSummaries int64  `json:"numeric_summaries"`
	Queries          int64  `json:"queries"`
	FilesConsidered  int64  `json:"files_considered"`
	FilesPruned      int64  `json:"files_pruned"`
	LastError        string `json:"last_error,omitempty"`
}
type predicateEvidence struct {
	key, pointer, token, number string
	version                     int
}

func initOptimizer(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS query_workload (
 tenant_id VARCHAR, field_key VARCHAR, pointer VARCHAR, hits BIGINT, first_seen BIGINT, last_seen BIGINT, last_token VARCHAR,
 PRIMARY KEY(tenant_id,field_key));
 CREATE TABLE IF NOT EXISTS file_synopses (
 tenant_id VARCHAR, field_key VARCHAR, batch_id VARCHAR, destination VARCHAR, source_rows BIGINT,
 complete BOOLEAN, tokens VARCHAR, format_version INTEGER, PRIMARY KEY(tenant_id,field_key,batch_id));
 CREATE TABLE IF NOT EXISTS optimizer_counters (id INTEGER PRIMARY KEY, queries BIGINT, considered BIGINT, pruned BIGINT);
 INSERT INTO optimizer_counters VALUES(1,0,0,0) ON CONFLICT DO NOTHING;`)
	return err
}

func (s *Store) ConfigureOptimizer(cfg OptimizerConfig) error {
	if cfg.MinQueries < 1 || cfg.MinQueries > 1000 || cfg.MinAge < 0 || cfg.MinAge > 24*time.Hour {
		return fmt.Errorf("invalid optimizer threshold or stability window")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.optimizer = cfg
	return nil
}

// The descriptor and version distinguish array membership from root extraction,
// including keys literally containing '*', '/', '~', or 'array:'. Existing root
// workload keys and version-1 summaries remain usable without rebuilding.
type arraySummaryPath struct {
	Array string `json:"array"`
	Child string `json:"child"`
}

// Supported positive comparisons at root scope or inside one array_any.
// The token includes the JSON type. Query literals are never persisted verbatim.
func scopedEvidence(p *Predicate, fields map[string]Field, parent *Field) (predicateEvidence, bool) {
	if p == nil {
		return predicateEvidence{}, false
	}
	f, ok := fields[p.FieldID]
	if !ok {
		return predicateEvidence{}, false
	}
	pointer := jsonPointer(f.Segments)
	if parent == nil {
		if f.ArrayDepth != 0 {
			return predicateEvidence{}, false
		}
	} else {
		if parent.ArrayDepth != 0 || f.ArrayDepth != 1 || f.ParentArrayID != parent.FieldID || f.CohortID != parent.CohortID || len(f.Segments) <= len(parent.Segments) {
			return predicateEvidence{}, false
		}
		descriptor, _ := json.Marshal(arraySummaryPath{Array: jsonPointer(parent.Segments), Child: jsonPointer(f.Segments[len(parent.Segments)+1:])})
		pointer = "array:" + string(descriptor)
	}
	var value any
	d := json.NewDecoder(bytes.NewReader(p.Value))
	d.UseNumber()
	if d.Decode(&value) != nil {
		return predicateEvidence{}, false
	}
	version := 1
	if parent != nil {
		version = 2
	}
	var token string
	switch v := value.(type) {
	case string:
		if p.Op != "eq" {
			return predicateEvidence{}, false
		}
		token = Hash([]byte("VARCHAR\x00" + v))
	case bool:
		if p.Op != "eq" {
			return predicateEvidence{}, false
		}
		token = Hash([]byte(fmt.Sprintf("BOOLEAN\x00%t", v)))
	case json.Number:
		switch p.Op {
		case "eq", "ne", "gt", "gte", "lt", "lte":
		default:
			return predicateEvidence{}, false
		}
		number, err := normalizeNumber(string(v))
		if err != nil {
			return predicateEvidence{}, false
		}
		if _, ok := exactDecimal(number); !ok {
			return predicateEvidence{}, false
		}
		path := numericSummaryPath{Path: f.Segments}
		version = 3
		if parent != nil {
			path.Array = true
			path.Parent = parent.Segments
			path.Path = f.Segments[len(parent.Segments)+1:]
			version = 4
		}
		descriptor, _ := json.Marshal(path)
		pointer = "numeric:" + string(descriptor)
		return predicateEvidence{key: Hash([]byte(pointer)), pointer: pointer, token: Hash([]byte("NUMBER\x00" + number)), number: number, version: version}, true
	default:
		return predicateEvidence{}, false
	}
	return predicateEvidence{key: Hash([]byte(pointer)), pointer: pointer, token: token, version: version}, true
}
func collectPredicateEvidence(p *Predicate, fields map[string]Field, out map[string]predicateEvidence) {
	collectScopedEvidence(p, fields, out, nil)
}
func collectScopedEvidence(p *Predicate, fields map[string]Field, out map[string]predicateEvidence, parent *Field) {
	if p == nil {
		return
	}
	if e, ok := scopedEvidence(p, fields, parent); ok {
		out[e.key] = e
	}
	for _, child := range p.And {
		collectScopedEvidence(child, fields, out, parent)
	}
	for _, child := range p.Or {
		collectScopedEvidence(child, fields, out, parent)
	}
	if p.ArrayAny != nil && parent == nil {
		if f, ok := fields[p.ArrayAny.ArrayFieldID]; ok && f.ArrayDepth == 0 {
			collectScopedEvidence(p.ArrayAny.Where, fields, out, &f)
		}
	}
	// NOT, array_none, nested quantifiers and aggregate element filters stay opaque.
}

// Called only after a fully successful execution. Telemetry is best effort and
// cannot turn a completed read into an error or persist raw query/result bodies.
func (s *Store) observeQuery(ctx context.Context, v Validation) {
	if !s.optimizer.Enabled {
		return
	}
	if err := s.checkDiskSpace(ctx); err != nil {
		s.optimizerError = err.Error()
		return
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.optimizerError = err.Error()
		return
	}
	defer tx.Rollback()
	now := time.Now().UnixNano()
	keys := make([]string, 0, len(v.evidence))
	for k := range v.evidence {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		e := v.evidence[k]
		_, err = tx.ExecContext(ctx, `INSERT INTO query_workload
 SELECT ?,?,?,1,?,?,? WHERE (SELECT count(*) FROM query_workload)<128
 AND (SELECT count(*) FROM query_workload WHERE tenant_id=?)<16
 ON CONFLICT(tenant_id,field_key) DO NOTHING`, v.Plan.TenantID, e.key, e.pointer, now, now, e.token, v.Plan.TenantID)
		if err != nil {
			break
		}
		// First insert has hits=1; equal timestamp avoids counting it twice.
		_, err = tx.ExecContext(ctx, `UPDATE query_workload SET hits=CASE WHEN last_seen<? THEN 1 ELSE least(hits+1,1000) END,
 first_seen=CASE WHEN last_seen<? THEN ? ELSE first_seen END,last_seen=?,last_token=?
 WHERE tenant_id=? AND field_key=? AND last_seen!=?`, now-int64(24*time.Hour), now-int64(24*time.Hour), now, now, e.token, v.Plan.TenantID, e.key, now)
		if err != nil {
			break
		}
	}
	if err == nil {
		_, err = tx.ExecContext(ctx, `UPDATE optimizer_counters SET queries=queries+1,considered=considered+?,pruned=pruned+? WHERE id=1`, v.ParquetFilesConsidered, v.ParquetFilesPruned)
	}
	if err == nil {
		err = s.checkDiskSpace(ctx)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		s.optimizerError = err.Error()
	}
}

// Optimize performs at most one bounded summary build. Publication is one local
// transaction; cancellation/crash leaves no partial summary. The app schedules it.
func (s *Store) Optimize(ctx context.Context) (err error) {
	workCtx, err := s.mu.Background(ctx, "optimizer", true)
	if err != nil {
		return err
	}
	ctx = workCtx
	defer s.mu.Unlock()
	defer func() {
		if err != nil && errors.Is(context.Cause(ctx), ErrBackgroundDeferred) {
			err = ErrBackgroundDeferred
		}
	}()
	if !s.optimizer.Enabled {
		return nil
	}
	defer func() {
		if err != nil && !errors.Is(context.Cause(ctx), ErrBackgroundDeferred) {
			s.optimizerError = err.Error()
		} else {
			s.optimizerError = ""
		}
	}()
	cutoff := time.Now().Add(-24 * time.Hour).UnixNano()
	if err = s.checkDiskSpace(ctx); err != nil {
		return err
	}
	if _, err = s.db.ExecContext(ctx, `DELETE FROM file_synopses WHERE batch_id NOT IN (SELECT batch_id FROM flush_batches WHERE state='published')
 OR NOT EXISTS (SELECT 1 FROM query_workload w WHERE w.tenant_id=file_synopses.tenant_id AND w.field_key=file_synopses.field_key AND w.last_seen>=?)`, cutoff); err != nil {
		return err
	}
	if _, err = s.db.ExecContext(ctx, `DELETE FROM query_workload WHERE last_seen<?`, cutoff); err != nil {
		return err
	}
	var count int
	if err = s.db.QueryRowContext(ctx, "SELECT count(*) FROM file_synopses").Scan(&count); err != nil {
		return err
	}
	if count >= optimizerMaxSummaries {
		return nil
	}
	var tenant, key, pointer, batch, dest string
	var expected int64
	err = s.db.QueryRowContext(ctx, `SELECT w.tenant_id,w.field_key,w.pointer,b.batch_id,b.destination,b.row_count
 FROM query_workload w JOIN flush_batches b ON b.tenant_id=w.tenant_id AND b.state='published'
 WHERE w.hits>=? AND w.first_seen<=? AND b.row_count<=10000
 AND (SELECT count(*) FROM file_synopses WHERE tenant_id=w.tenant_id)<64
 AND EXISTS(SELECT 1 FROM revisions r JOIN heads h ON h.tenant_id=r.tenant_id AND h.record_id=r.record_id AND h.revision=r.revision WHERE r.flush_batch=b.batch_id AND NOT h.deleted)
 AND NOT EXISTS(SELECT 1 FROM file_synopses i WHERE i.tenant_id=w.tenant_id AND i.field_key=w.field_key AND i.batch_id=b.batch_id)
 AND (SELECT payload_bytes+row_count*4096 FROM archive_sizes a WHERE a.batch_id=b.batch_id AND a.tenant_id=b.tenant_id AND a.destination=b.destination AND a.row_count=b.row_count)<=?
 ORDER BY w.hits DESC,w.last_seen DESC,b.created_at,b.batch_id LIMIT 1`, s.optimizer.MinQueries, time.Now().Add(-s.optimizer.MinAge).UnixNano(), optimizerMaxBuildBytes).Scan(&tenant, &key, &pointer, &batch, &dest, &expected)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	// Use the same DuckDB JSON-pointer semantics as the executor, including
	// literal escaped keys and heterogeneous paths crossing array-valued nodes.
	defer s.clearWorkerArchives()
	if err = s.stageWorkerArchives(ctx, []string{batch}); err != nil {
		return err
	}
	if strings.HasPrefix(pointer, "numeric:") {
		return s.buildNumericSummary(ctx, tenant, key, pointer, batch, dest, expected)
	}
	query := `SELECT json_type(data,?),json_extract_string(data,?) FROM worker_archive_rows`
	args := []any{pointer, pointer}
	version := 1
	var actual int64
	complete := true
	if strings.HasPrefix(pointer, "array:") {
		version = 2
		var path arraySummaryPath
		if err = json.Unmarshal([]byte(strings.TrimPrefix(pointer, "array:")), &path); err != nil {
			return err
		}
		if path.Array == "" || path.Child == "" {
			return fmt.Errorf("invalid array summary descriptor")
		}
		// Charge all retained revisions, before any element filters. Nonarrays
		// are masked before json_each, just as they are in the exact executor.
		base := `WITH inputs AS (SELECT CASE WHEN json_type(data,?)='ARRAY' THEN json_extract(data,?) ELSE '[]'::JSON END AS elements FROM worker_archive_rows) `
		var expanded int64
		if err = s.db.QueryRowContext(ctx, base+`SELECT count(*),coalesce(sum(json_array_length(elements)),0) FROM inputs`, path.Array, path.Array).Scan(&actual, &expanded); err != nil {
			return err
		}
		if actual != expected {
			return fmt.Errorf("summary source row count differs from published batch")
		}
		if expanded > optimizerMaxArrayElements {
			complete = false
		}
		query = base + `SELECT json_type(e.value,?),json_extract_string(e.value,?) FROM inputs CROSS JOIN LATERAL json_each(elements) e`
		args = []any{path.Array, path.Array, path.Child, path.Child}
	}
	tokens := map[string]bool{}
	if complete {
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var typ, value sql.NullString
			if err = rows.Scan(&typ, &value); err != nil {
				break
			}
			if version == 1 {
				actual++
			}
			if complete && value.Valid && (typ.String == "VARCHAR" || typ.String == "BOOLEAN") {
				tokens[Hash([]byte(typ.String+"\x00"+value.String))] = true
				if len(tokens) > 128 {
					complete = false
					tokens = map[string]bool{}
				}
			}
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return err
		}
	}
	if actual != expected {
		return fmt.Errorf("summary source row count differs from published batch")
	}
	encoded, err := json.Marshal(tokens)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO file_synopses VALUES(?,?,?,?,?,?,?,?)`, tenant, key, batch, dest, actual, complete, string(encoded), version)
	return err
}

func (s *Store) optimizerStatus(ctx context.Context) (OptimizerStatus, error) {
	out := OptimizerStatus{Enabled: s.optimizer.Enabled, LastError: s.optimizerError}
	err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM query_workload),(SELECT count(*) FROM file_synopses),
 (SELECT count(*) FROM file_synopses WHERE complete),(SELECT count(*) FROM file_synopses WHERE format_version IN (2,4)),(SELECT count(*) FROM file_synopses WHERE format_version IN (3,4)),queries,considered,pruned FROM optimizer_counters WHERE id=1`).Scan(&out.TrackedFields, &out.Summaries, &out.UsableSummaries, &out.ArraySummaries, &out.NumericSummaries, &out.Queries, &out.FilesConsidered, &out.FilesPruned)
	return out, err
}

// Proof of impossibility: AND needs one impossible branch, OR needs all.
// For array_any, absence of a required value in the entire file proves absence
// in each element. Presence never proves co-occurrence or a matching parent.
func impossible(p *Predicate, fields map[string]Field, summaries map[string]fileSynopsis) bool {
	return scopedImpossible(p, fields, summaries, nil)
}
func scopedImpossible(p *Predicate, fields map[string]Field, summaries map[string]fileSynopsis, parent *Field) bool {
	if p == nil {
		return false
	}
	if len(p.And) > 0 {
		for _, child := range p.And {
			if scopedImpossible(child, fields, summaries, parent) {
				return true
			}
		}
		return false
	}
	if len(p.Or) > 0 {
		for _, child := range p.Or {
			if !scopedImpossible(child, fields, summaries, parent) {
				return false
			}
		}
		return true
	}
	if p.ArrayAny != nil && parent == nil {
		if f, ok := fields[p.ArrayAny.ArrayFieldID]; ok && f.ArrayDepth == 0 {
			return scopedImpossible(p.ArrayAny.Where, fields, summaries, &f)
		}
		return false
	}
	e, ok := scopedEvidence(p, fields, parent)
	if !ok {
		return false
	}
	index, ok := summaries[e.key]
	if !ok {
		return false
	}
	if e.number != "" {
		return index.numeric != nil && index.numeric.impossible(p.Op, e.number)
	}
	return index.tokens != nil && !index.tokens[e.token]
}

func (s *Store) pruneArchives(ctx context.Context, r *parquetRead, v *Validation) error {
	v.ParquetFilesConsidered = len(r.files)
	if !s.optimizer.Enabled || len(v.evidence) == 0 {
		return nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT i.batch_id,i.field_key,i.tokens,i.format_version FROM file_synopses i JOIN flush_batches b ON b.batch_id=i.batch_id
 WHERE i.tenant_id=? AND b.tenant_id=i.tenant_id AND b.state='published' AND i.complete AND i.format_version IN (1,2,3,4) AND i.destination=b.destination AND i.source_rows=b.row_count`, v.Plan.TenantID)
	if err != nil {
		return err
	}
	indexes := map[string]map[string]fileSynopsis{}
	for rows.Next() {
		var batch, key, raw string
		var version int
		if err = rows.Scan(&batch, &key, &raw, &version); err != nil {
			break
		}
		e, ok := v.evidence[key]
		if !ok || version != e.version {
			continue
		}
		if indexes[batch] == nil {
			indexes[batch] = map[string]fileSynopsis{}
		}
		if version >= 3 {
			if numeric, valid := decodeNumericSynopsis(raw); valid {
				indexes[batch][key] = fileSynopsis{numeric: numeric}
			}
			continue
		}
		var tokens map[string]bool
		if json.Unmarshal([]byte(raw), &tokens) != nil || tokens == nil || len(tokens) > 128 {
			continue
		}
		valid := true
		for token, present := range tokens {
			if !present || len(token) != 71 || token[:7] != "sha256:" {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}
		indexes[batch][key] = fileSynopsis{tokens: tokens}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	var kept []archiveFile
	for _, f := range r.files {
		if impossible(v.Plan.Where, v.fields, indexes[f.id]) {
			r.excluded = append(r.excluded, f.id)
		} else {
			kept = append(kept, f)
		}
	}
	r.files = kept
	v.ParquetFilesPruned = len(r.excluded)
	return nil
}
