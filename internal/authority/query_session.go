package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"jsonstorage/internal/records"
)

var ErrQueryBudget = errors.New("whole-query work budget exhausted")

// QueryBudget is server configuration, never a model-controlled allowance.
// Byte counters bound admitted payload/representation work, NOT physical I/O,
// DuckDB RSS, Go heap, or CPU. The session deadline spans every operation.
type QueryBudget struct {
	Records, RawBytes, WorkBytes, Cells, ResultBytes, ProjectionBytes int
	Operations, Scopes, Projections                                   int
	Timeout                                                           time.Duration
}

func DefaultQueryBudget() QueryBudget {
	return QueryBudget{1000, 8 << 20, 32 << 20, 100000, 2 << 20, 8 << 20, 64, 16, 8, 30 * time.Second}
}

type QueryUsage struct {
	Records, RawBytes, WorkBytes, Cells, ResultBytes, ProjectionBytes int
	Operations, Scopes, Projections                                   int
	DurableProjectionHits, TelemetryFailures                          int
	CatalogHits                                                       int
}

type ScopeEvidence struct {
	ID                         string           `json:"scope_id"`
	Snapshot                   string           `json:"snapshot"`
	Kind                       string           `json:"scope_kind"`
	RequestedRecords           int              `json:"requested_records"`
	MissingIDs                 []string         `json:"missing_ids"`
	CollectionCoverageKnown    bool             `json:"collection_coverage_known"` // Stored selection cannot establish upstream completeness.
	Selector                   MetadataSelector `json:"selector,omitempty"`
	PublishedSelectionComplete bool             `json:"published_selection_complete"`
	records.SampleCatalog
}

type RelationshipAssessment struct {
	Snapshot   string            `json:"snapshot"`
	LeftScope  string            `json:"left_scope"`
	RightScope string            `json:"right_scope"`
	Keys       []records.KeyPair `json:"keys"`
	records.RelationshipEvidence
}

type NumericMatch struct {
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
	Ordinals []int  `json:"ordinals"`
}

type readerScope struct {
	evidence      ScopeEvidence
	docs          []records.SampleRecord
	bytes         int
	refs          []projectionRef
	ids           []string
	selector      MetadataSelector
	catalogCached bool
}

// QuerySession owns one transaction on a private reader engine. Selected typed
// projections are local temporary tables, automatically built on first use and
// reused within this snapshot. Close rolls them back. Learning-enabled sessions
// may read durable artifacts and report optional demand, but never write the lake.
// This is an internal interface, not a public query API.
type QuerySession struct {
	mu               sync.Mutex
	tx               *sql.Tx
	ctx              context.Context
	cancel           context.CancelFunc
	tenant, snapshot string
	budget           QueryBudget
	usage            QueryUsage
	err              error
	scopes           map[string]*readerScope
	projections      map[string]string
	learning         *ProjectionLearning
	binding          string
	published        int64
	observed         map[string]bool
	durable          map[string]bool
}

func validateQueryBudget(b QueryBudget) error {
	hard := DefaultQueryBudget()
	if b.Records < 1 || b.Records > hard.Records || b.RawBytes < 1 || b.RawBytes > hard.RawBytes || b.WorkBytes < 1 || b.WorkBytes > hard.WorkBytes || b.Cells < 1 || b.Cells > hard.Cells || b.ResultBytes < 1 || b.ResultBytes > hard.ResultBytes || b.ProjectionBytes < 1 || b.ProjectionBytes > hard.ProjectionBytes || b.Operations < 1 || b.Operations > hard.Operations || b.Scopes < 1 || b.Scopes > hard.Scopes || b.Projections < 1 || b.Projections > hard.Projections || b.Timeout < time.Millisecond || b.Timeout > time.Minute {
		return ErrInvalid
	}
	return nil
}

// OpenQuerySession is reference-test-only. Use ReaderClient or ReaderPool in
// normal builds so every native session has process-lifetime reader protection.
func OpenQuerySession(ctx context.Context, db *sql.DB, tenant string, b QueryBudget) (*QuerySession, error) {
	if !referenceReadersEnabled {
		return nil, ErrUnguardedReader
	}
	return openQuerySession(ctx, db, tenant, b)
}

func openQuerySession(ctx context.Context, db *sql.DB, tenant string, b QueryBudget) (*QuerySession, error) {
	if !validID(tenant) || validateQueryBudget(b) != nil {
		return nil, ErrInvalid
	}
	work, cancel := context.WithTimeout(ctx, b.Timeout)
	tx, err := db.BeginTx(work, nil)
	if err != nil {
		cancel()
		return nil, err
	}
	// Pin the publication prefix and catalog identity before reading any evidence.
	var count int
	var sequence int64
	var binding string
	err = tx.QueryRowContext(work, "SELECT count(*),coalesce(max(sequence),0) FROM lake.write_progress WHERE tenant=?", tenant).Scan(&count, &sequence)
	if err == nil && (count > 1 || sequence < 0) {
		err = ErrInvariant
	}
	if err == nil {
		err = tx.QueryRowContext(work, "SELECT count(*),coalesce(min(binding),'') FROM lake.write_fence").Scan(&count, &binding)
		if err == nil && (count != 1 || !validID(binding)) {
			err = ErrInvariant
		}
	}
	if err != nil {
		tx.Rollback()
		cancel()
		return nil, err
	}
	snapshot, _ := json.Marshal([]any{binding, tenant, sequence})
	return &QuerySession{tx: tx, ctx: work, cancel: cancel, tenant: tenant, snapshot: records.Hash(snapshot), budget: b, scopes: map[string]*readerScope{}, projections: map[string]string{}, binding: binding, published: sequence, observed: map[string]bool{}, durable: map[string]bool{}}, nil
}

func (q *QuerySession) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	// On successful completion, roll back synchronously before canceling the
	// transaction context. Canceling first lets database/sql's background
	// rollback race Close and report ErrTxDone before native cleanup finishes.
	defer q.cancel()
	q.err = sql.ErrTxDone
	err := q.tx.Rollback()
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}

func (q *QuerySession) Usage() QueryUsage { q.mu.Lock(); defer q.mu.Unlock(); return q.usage }

func (q *QuerySession) start() error {
	if q.err != nil {
		return q.err
	}
	if err := q.ctx.Err(); err != nil {
		q.err = err
		return err
	}
	q.usage.Operations++
	return q.check()
}

func (q *QuerySession) check() error {
	u, b := q.usage, q.budget
	if u.Records > b.Records || u.RawBytes > b.RawBytes || u.WorkBytes > b.WorkBytes || u.Cells > b.Cells || u.ResultBytes > b.ResultBytes || u.ProjectionBytes > b.ProjectionBytes || u.Operations > b.Operations || u.Scopes > b.Scopes || u.Projections > b.Projections {
		q.err = ErrQueryBudget
		return q.err
	}
	return nil
}

func (q *QuerySession) result(v any) error {
	if err := q.ctx.Err(); err != nil {
		q.err = err
		return err
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	q.usage.ResultBytes += len(body)
	return q.check()
}

// Inspect automatically infers structural metadata for this exact ID set.
// It never labels an ID sample as an exhaustive collection or a business schema.
func (q *QuerySession) Inspect(ids []string) (ScopeEvidence, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.start(); err != nil {
		return ScopeEvidence{}, err
	}
	if len(ids) == 0 || len(ids) > q.budget.Records {
		return ScopeEvidence{}, ErrInvalid
	}
	sorted := append([]string{}, ids...)
	sort.Strings(sorted)
	for i, id := range sorted {
		if !validID(id) || (i > 0 && id == sorted[i-1]) {
			return ScopeEvidence{}, ErrInvalid
		}
	}
	return q.inspectSelection(sorted, nil)
}

// InspectSelector exhausts a bounded metadata-selected set at this publication
// snapshot. Completeness here does not assert completeness of upstream ingestion.
func (q *QuerySession) InspectSelector(selector MetadataSelector) (ScopeEvidence, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.start(); err != nil {
		return ScopeEvidence{}, err
	}
	if err := validateSelector(selector); err != nil {
		return ScopeEvidence{}, err
	}
	copy := MetadataSelector{}
	for k, v := range selector {
		copy[k] = v
	}
	return q.inspectSelection(nil, copy)
}

func (q *QuerySession) inspectSelection(ids []string, selector MetadataSelector) (ScopeEvidence, error) {
	id := records.Hash([]byte(q.snapshot + scopeKey(q.tenant, ids, selector)))
	if cached := q.scopes[id]; cached != nil {
		return q.scopeResult(cached.evidence)
	}
	q.usage.Scopes++
	if err := q.check(); err != nil {
		return ScopeEvidence{}, err
	}
	selection, args := selectionSQL(q.tenant, ids, selector)
	// Read only bounded identity columns; warm profiling never requests data.
	rows, err := q.tx.QueryContext(q.ctx, `SELECT id,revision,hash`+selection+` LIMIT `+strconv.Itoa(q.budget.Records-q.usage.Records+1), args...)
	if err != nil {
		return ScopeEvidence{}, err
	}
	s := &readerScope{ids: ids, selector: selector, refs: []projectionRef{}}
	seen := map[string]bool{}
	for rows.Next() {
		var ref projectionRef
		if err = rows.Scan(&ref.ID, &ref.Revision, &ref.Hash); err != nil {
			break
		}
		if seen[ref.ID] || !validID(ref.ID) || ref.Revision < 1 || len(ref.Hash) != len(records.Hash(nil)) {
			err = ErrInvariant
			break
		}
		seen[ref.ID] = true
		s.refs = append(s.refs, ref)
		q.usage.Records++
		if err = q.check(); err != nil {
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return ScopeEvidence{}, err
	}
	sort.Slice(s.refs, func(i, j int) bool { return s.refs[i].ID < s.refs[j].ID })
	cat, hit, err := q.cachedCatalog(s)
	if err != nil {
		return ScopeEvidence{}, err
	}
	if !hit {
		if err = q.loadScopeData(s); err != nil {
			return ScopeEvidence{}, err
		}
		q.usage.WorkBytes += s.bytes
		if err = q.check(); err != nil {
			return ScopeEvidence{}, err
		}
		cat, err = records.InferSample(q.ctx, s.docs)
	}
	if err != nil {
		if errors.Is(err, records.ErrExactProjectionLimit) {
			q.err = ErrQueryBudget
			return ScopeEvidence{}, q.err
		}
		return ScopeEvidence{}, err
	}
	fieldIDs := map[string]string{}
	for i := range cat.Fields {
		f := &cat.Fields[i]
		// An explicit record set is not a discovered structural cohort. Keep the
		// legacy cohort slot empty; scope provenance lives on ScopeEvidence.
		f.FieldID = records.Hash([]byte(id + f.Path))
		fieldIDs[pathKey(f.Segments)] = f.FieldID
		q.usage.Cells += int(f.Occurrences)
	}
	if err := q.check(); err != nil {
		return ScopeEvidence{}, err
	}
	for i := range cat.Fields {
		f := &cat.Fields[i]
		for j, s := range f.Segments {
			if s.Array {
				f.ParentArrayID = fieldIDs[pathKey(f.Segments[:j])]
			}
		}
	}
	e := ScopeEvidence{ID: id, Snapshot: q.snapshot, Kind: "explicit_record_set", RequestedRecords: len(ids), MissingIDs: []string{}, SampleCatalog: cat}
	if selector != nil {
		e.Kind = "metadata_selector"
		e.Selector = selector
		e.PublishedSelectionComplete = true
		e.RequestedRecords = len(s.refs)
	}
	for _, id := range ids {
		if !seen[id] {
			e.MissingIDs = append(e.MissingIDs, id)
		}
	}
	s.evidence = e
	q.scopes[e.ID] = s
	return q.scopeResult(e)
}

func pathKey(p []records.Segment) string {
	if p == nil {
		p = []records.Segment{}
	}
	b, _ := json.Marshal(p)
	return string(b)
}

func (q *QuerySession) scopeResult(e ScopeEvidence) (ScopeEvidence, error) {
	if err := q.result(e); err != nil {
		return ScopeEvidence{}, err
	}
	// Do not let callers mutate the cached evidence used for safety decisions.
	b, _ := json.Marshal(e)
	var copy ScopeEvidence
	_ = json.Unmarshal(b, &copy)
	return copy, nil
}

func (q *QuerySession) field(scope, field string) (*readerScope, records.Field, error) {
	s := q.scopes[scope]
	if s == nil {
		return nil, records.Field{}, ErrInvalid
	}
	for _, f := range s.evidence.Fields {
		if f.FieldID == field {
			return s, f, nil
		}
	}
	return nil, records.Field{}, ErrInvalid
}

// NumericMatches returns element evidence, not a distinct-record count. It uses
// only validated typed values; missing/unknown records are reported by Inspect.
func (q *QuerySession) NumericMatches(scope, field, op, number string) ([]NumericMatch, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.start(); err != nil {
		return nil, err
	}
	operator := map[string]string{"eq": "=", "ne": "<>", "lt": "<", "lte": "<=", "gt": ">", "gte": ">="}[op]
	if operator == "" {
		return nil, ErrInvalid
	}
	decimal, err := records.ExactDecimal(number)
	if err != nil {
		return nil, err
	}
	s, f, err := q.field(scope, field)
	if err != nil {
		return nil, err
	}
	if !s.evidence.Complete || len(s.evidence.MissingIDs) > 0 {
		return nil, errors.New("numeric execution requires complete selected-record evidence")
	}
	if f.Types["number"] == 0 || f.UnsafeNumbers > 0 {
		return nil, records.ErrExactNumericRange
	}
	table, err := q.numericProjection(s, f)
	if err != nil {
		return nil, err
	}
	rows, err := q.tx.QueryContext(q.ctx, `SELECT record_id,revision,to_json(ordinals)::VARCHAR FROM `+table+` WHERE state='number' AND number `+operator+` CAST(? AS DECIMAL(38,18)) ORDER BY record_id,ordinals`, decimal)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []NumericMatch{}
	for rows.Next() {
		var m NumericMatch
		var ordinals string
		if err := rows.Scan(&m.ID, &m.Revision, &ordinals); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(ordinals), &m.Ordinals); err != nil {
			return nil, err
		}
		if err := q.result(m); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Array brackets and separators are output too.
	q.usage.ResultBytes += 2
	if len(out) > 1 {
		q.usage.ResultBytes += len(out) - 1
	}
	if err := q.check(); err != nil {
		return nil, err
	}
	q.observeProjection(s, f)
	return out, nil
}

func (q *QuerySession) numericProjection(s *readerScope, f records.Field) (string, error) {
	key := s.evidence.ID + f.FieldID
	if table := q.projections[key]; table != "" {
		return table, nil
	}
	q.usage.Projections++
	if err := q.check(); err != nil {
		return "", err
	}
	if table, hit, err := q.durableProjection(s, f); err != nil || hit {
		return table, err
	}
	if err := q.loadScopeData(s); err != nil {
		return "", err
	}
	q.usage.WorkBytes += s.bytes
	if err := q.check(); err != nil {
		return "", err
	}
	type projected struct {
		ID       string              `json:"id"`
		Revision string              `json:"revision"`
		Cells    []records.ExactCell `json:"cells"`
	}
	all := []projected{}
	for _, d := range s.docs {
		if err := q.ctx.Err(); err != nil {
			return "", err
		}
		cells, err := records.ProjectExactNumbers(d.Data, f.Segments, q.budget.Cells-q.usage.Cells, q.budget.ProjectionBytes)
		if err != nil {
			if errors.Is(err, records.ErrExactProjectionLimit) {
				q.err = ErrQueryBudget
				return "", q.err
			}
			return "", err
		}
		for _, c := range cells {
			if c.State == "unsupported" {
				return "", records.ErrExactNumericRange
			}
		}
		q.usage.Cells += len(cells)
		row := projected{d.ID, strconv.FormatInt(d.Revision, 10), cells}
		b, _ := json.Marshal(row)
		q.usage.ProjectionBytes += len(b) + 1
		if err := q.check(); err != nil {
			return "", err
		}
		all = append(all, row)
	}
	q.usage.ProjectionBytes += 2
	if err := q.check(); err != nil {
		return "", err
	}
	body, _ := json.Marshal(all)
	table := "query_numeric_" + strings.TrimPrefix(records.Hash([]byte(key)), "sha256:")
	// Only a server-generated hex identifier is interpolated into SQL.
	if _, err := q.tx.ExecContext(q.ctx, `CREATE TEMP TABLE `+table+` (record_id VARCHAR,revision BIGINT,ordinals BIGINT[],state VARCHAR,number DECIMAL(38,18))`); err != nil {
		q.err = err
		return "", err
	}
	_, err := q.tx.ExecContext(q.ctx, `INSERT INTO `+table+`
SELECT json_extract_string(r.value,'$.id'),CAST(json_extract_string(r.value,'$.revision') AS BIGINT),
CAST(json_extract(c.value,'$.ordinals') AS BIGINT[]),json_extract_string(c.value,'$.state'),
CAST(json_extract_string(c.value,'$.decimal') AS DECIMAL(38,18))
FROM json_each($1::JSON) r,json_each(r.value,'$.cells') c`, string(body))
	if err != nil {
		q.err = err
		return "", err
	}
	q.projections[key] = table
	return table, nil
}

// AssessKeys evaluates an explicit field mapping. It cannot execute a join or
// turn user/model descriptions into authoritative relationships.
func (q *QuerySession) AssessKeys(left, right string, pairs [][2]string) (RelationshipAssessment, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.start(); err != nil {
		return RelationshipAssessment{}, err
	}
	if len(pairs) < 1 || len(pairs) > 4 {
		return RelationshipAssessment{}, ErrInvalid
	}
	l, r := q.scopes[left], q.scopes[right]
	if l == nil || r == nil {
		return RelationshipAssessment{}, ErrInvalid
	}
	keys := []records.KeyPair{}
	for _, pair := range pairs {
		_, lf, err := q.field(left, pair[0])
		if err != nil {
			return RelationshipAssessment{}, err
		}
		_, rf, err := q.field(right, pair[1])
		if err != nil {
			return RelationshipAssessment{}, err
		}
		keys = append(keys, records.KeyPair{Left: append([]records.Segment{}, lf.Segments...), Right: append([]records.Segment{}, rf.Segments...)})
	}
	if err := q.loadScopeData(l); err != nil {
		return RelationshipAssessment{}, err
	}
	if err := q.loadScopeData(r); err != nil {
		return RelationshipAssessment{}, err
	}
	q.usage.WorkBytes += l.bytes + r.bytes
	if err := q.check(); err != nil {
		return RelationshipAssessment{}, err
	}
	e, err := records.AssessRelationship(q.ctx, l.docs, r.docs, keys)
	if err != nil {
		return RelationshipAssessment{}, err
	}
	if !l.evidence.Complete || !r.evidence.Complete || len(l.evidence.MissingIDs) > 0 || len(r.evidence.MissingIDs) > 0 {
		e.Status = "insufficient_evidence"
		e.Reason = "incomplete_selected_scope"
	}
	out := RelationshipAssessment{q.snapshot, left, right, keys, e}
	if err := q.result(out); err != nil {
		return RelationshipAssessment{}, err
	}
	return out, nil
}
