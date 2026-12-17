package authority

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/records"
)

const readerQueryVersion = 1
const readerRequestBytes = 256 << 10
const readerResponseBytes = 2 << 20
const readerDiagnosticBytes = 16 << 10

var ErrReaderProtocol = errors.New("invalid reader query protocol")
var ErrReaderOutputLimit = errors.New("reader output limit exceeded")
var ErrUnguardedReader = errors.New("direct readers require the isolated authority_reference qualification build; use ReaderClient or ReaderPool")

// ReaderQuery is a bounded, one-shot plan, not SQL or a shell command. Scope
// aliases refer only to selections in this request. Paths must exactly match
// inferred catalog paths; they are never interpolated into SQL.
type ReaderQuery struct {
	Scopes     []ReaderQueryScope     `json:"scopes"`
	Operations []ReaderQueryOperation `json:"operations"`
	Point      *ReaderPointQuery      `json:"point,omitempty"` // Exclusive of scopes/operations.
}

type ReaderPointQuery struct {
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
}

type ReaderPointResult struct {
	Found    bool   `json:"found"`
	Data     string `json:"data"` // Exact stored bytes; never decoded through float64.
	Hash     string `json:"hash"`
	Metadata string `json:"metadata"`
}

type ReaderQueryScope struct {
	Alias    string           `json:"alias"`
	IDs      []string         `json:"ids,omitempty"`
	Selector MetadataSelector `json:"selector,omitempty"`
}

type ReaderQueryOperation struct {
	Kind       string      `json:"kind"` // numeric_matches or assess_keys; inspection is implicit.
	Scope      string      `json:"scope"`
	FieldPath  string      `json:"field_path,omitempty"`
	Operator   string      `json:"operator,omitempty"`
	Number     string      `json:"number,omitempty"` // Exact token, never float64.
	RightScope string      `json:"right_scope,omitempty"`
	Keys       [][2]string `json:"keys,omitempty"` // Explicit left/right paths; up to four.
}

type ReaderQueryResult struct {
	Version     int                          `json:"version"`
	RequestHash string                       `json:"request_hash"`
	Scopes      []ScopeEvidence              `json:"scopes"` // Same order as request scopes.
	Operations  []ReaderQueryOperationResult `json:"operations"`
	Usage       QueryUsage                   `json:"usage"`
	Timing      *ReaderTiming                `json:"timing,omitempty"` // Diagnostic durations, never query evidence.
	Point       *ReaderPointResult           `json:"point,omitempty"`
}

type ReaderTiming struct {
	AdmissionMS, EngineSetupMS, SessionOpenMS, ExecuteMS, SessionCloseMS, EngineCloseMS int64
	EngineOpenMS, ExtensionsMS, AttachMS                                                int64
}

type readerTimingKey struct{}

type ReaderQueryOperationResult struct {
	Kind       string                  `json:"kind"`
	Matches    []NumericMatch          `json:"matches,omitempty"` // Element matches, NOT device counts.
	Assessment *RelationshipAssessment `json:"assessment,omitempty"`
}

type readerQueryRequest struct {
	Version int         `json:"version"`
	Tenant  string      `json:"tenant"`
	Binding string      `json:"binding"`
	Query   ReaderQuery `json:"query"`
}

func validateReaderQuery(q ReaderQuery) error {
	if q.Point != nil {
		if !validID(q.Point.ID) || q.Point.Revision < 1 || len(q.Scopes) != 0 || len(q.Operations) != 0 {
			return ErrInvalid
		}
		return nil
	}
	hard := DefaultQueryBudget()
	if len(q.Scopes) < 1 || len(q.Scopes) > hard.Scopes || len(q.Scopes)+len(q.Operations) > hard.Operations {
		return ErrInvalid
	}
	aliases := map[string]bool{}
	ids, size := 0, 0
	for _, s := range q.Scopes {
		if !validID(s.Alias) || aliases[s.Alias] || (len(s.IDs) == 0) == (s.Selector == nil) {
			return ErrInvalid
		}
		aliases[s.Alias] = true
		size += len(s.Alias)
		ids += len(s.IDs)
		if ids > hard.Records {
			return ErrInvalid
		}
		seen := map[string]bool{}
		for _, id := range s.IDs {
			if !validID(id) || seen[id] {
				return ErrInvalid
			}
			seen[id] = true
			size += len(id)
			if size > readerRequestBytes {
				return ErrQueryBudget
			}
		}
		if s.Selector != nil {
			if len(s.IDs) != 0 || validateSelector(s.Selector) != nil {
				return ErrInvalid
			}
			for k, v := range s.Selector {
				size += len(k) + len(v)
			}
		}
	}
	pathOK := func(p string) bool { return p != "" && len(p) <= 2048 && utf8.ValidString(p) }
	for _, o := range q.Operations {
		if !aliases[o.Scope] {
			return ErrInvalid
		}
		switch o.Kind {
		case "numeric_matches":
			if !pathOK(o.FieldPath) || o.RightScope != "" || len(o.Keys) != 0 || len(o.Number) > 256 {
				return ErrInvalid
			}
			switch o.Operator {
			case "eq", "ne", "lt", "lte", "gt", "gte":
			default:
				return ErrInvalid
			}
			if _, err := records.ExactDecimal(o.Number); err != nil {
				return err
			}
		case "assess_keys":
			if !aliases[o.RightScope] || o.FieldPath != "" || o.Operator != "" || o.Number != "" || len(o.Keys) < 1 || len(o.Keys) > 4 {
				return ErrInvalid
			}
			for _, k := range o.Keys {
				if !pathOK(k[0]) || !pathOK(k[1]) {
					return ErrInvalid
				}
			}
		default:
			return ErrInvalid
		}
	}
	return nil
}

func decodeReaderJSON(body []byte, v any) error {
	canonical, err := records.CanonicalJSON(body)
	if err != nil {
		return ErrReaderProtocol
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return ErrReaderProtocol
	}
	// Both ends generate this internal wire format. Require a lossless typed
	// round trip: encoding/json otherwise accepts case-folded field names and
	// silently discards extra elements in fixed-length key-pair arrays.
	roundtrip, err := json.Marshal(v)
	if err != nil {
		return ErrReaderProtocol
	}
	roundtrip, err = records.CanonicalJSON(roundtrip)
	if err != nil || !bytes.Equal(canonical, roundtrip) {
		return ErrReaderProtocol
	}
	return nil
}

// queryOutput never blocks on consumers. Overflow cancels the supervised worker
// while continuing to drain/discard pipe bytes until Wait completes. Only stdout
// is retained; stderr content is never returned as a query result or error.
type queryOutput struct {
	buf            bytes.Buffer
	remaining      int
	keep, exceeded bool
	cancel         context.CancelFunc
}

func (w *queryOutput) Write(p []byte) (int, error) {
	n := len(p)
	accept := min(n, w.remaining)
	if w.keep {
		_, _ = w.buf.Write(p[:accept])
	}
	w.remaining -= accept
	if accept < n {
		w.exceeded = true
		w.cancel()
	}
	return n, nil
}

// RunQuery runs a trusted worker through durable admission. Tenant comes from
// the server, not the plan. It overrides all three standard streams with bounded
// protocol I/O. Results are withheld on failed exit, failed registration release,
// cancellation, overflow, malformed output or a mismatched request/domain.
// Use the dedicated worker, which validates registration before opening its lake.
// The reference harness may use ServeReaderQuery only in its explicit test build.
func (g *ReaderGuard) RunQuery(ctx context.Context, tenant string, spec ReaderProcess, query ReaderQuery) (ReaderQueryResult, error) {
	if !validID(tenant) {
		return ReaderQueryResult{}, ErrInvalid
	}
	if err := validateReaderQuery(query); err != nil {
		return ReaderQueryResult{}, err
	}
	request := readerQueryRequest{readerQueryVersion, tenant, g.s.Binding, query}
	body, err := json.Marshal(request)
	if err != nil {
		return ReaderQueryResult{}, ErrInvalid
	}
	if len(body) > readerRequestBytes {
		return ReaderQueryResult{}, ErrQueryBudget
	}
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	out := &queryOutput{remaining: readerResponseBytes, keep: true, cancel: cancel}
	diagnostics := &queryOutput{remaining: readerDiagnosticBytes, cancel: cancel}
	spec.Stdin, spec.Stdout, spec.Stderr = bytes.NewReader(body), out, diagnostics
	err = g.RunProcess(work, tenant, spec)
	if out.exceeded || diagnostics.exceeded {
		err = errors.Join(err, ErrReaderOutputLimit)
	}
	if err == nil {
		err = work.Err()
	}
	if err != nil {
		return ReaderQueryResult{}, err
	}
	return validateReaderResult(ctx, out.buf.Bytes(), body, query)
}

func validateReaderResult(ctx context.Context, encoded, body []byte, query ReaderQuery) (ReaderQueryResult, error) {
	var result ReaderQueryResult
	if err := decodeReaderJSON(encoded, &result); err != nil {
		return ReaderQueryResult{}, err
	}
	if result.Version != readerQueryVersion || result.RequestHash != records.Hash(body) || len(result.Scopes) != len(query.Scopes) || len(result.Operations) != len(query.Operations) {
		return ReaderQueryResult{}, ErrReaderProtocol
	}
	if (query.Point == nil) != (result.Point == nil) {
		return ReaderQueryResult{}, ErrReaderProtocol
	}
	if p := result.Point; p != nil {
		if (!p.Found && (p.Data != "" || p.Hash != "" || p.Metadata != "")) || (p.Found && (p.Hash != records.Hash([]byte(p.Data)) || !json.Valid([]byte(p.Data)) || !json.Valid([]byte(p.Metadata)))) {
			return ReaderQueryResult{}, ErrReaderProtocol
		}
	}
	for i, o := range result.Operations {
		if o.Kind != query.Operations[i].Kind || (o.Kind == "assess_keys" && (o.Assessment == nil || o.Assessment.Executable || len(o.Matches) != 0)) || (o.Kind == "numeric_matches" && o.Assessment != nil) {
			return ReaderQueryResult{}, ErrReaderProtocol
		}
	}
	if err := ctx.Err(); err != nil {
		return ReaderQueryResult{}, err
	}
	return result, nil
}

// ServeReaderQuery is reference-test-only; normal builds reject direct entry.
// RunReaderWorker and RunPooledReaderWorker validate durable admission before
// opening their private engine and invoking the unexported implementation.
func ServeReaderQuery(ctx context.Context, db *sql.DB, budget QueryBudget, learning *ProjectionLearning, input io.Reader, output io.Writer) error {
	if !referenceReadersEnabled {
		return ErrUnguardedReader
	}
	return serveReaderQuery(ctx, db, budget, learning, input, output)
}

func serveReaderQuery(ctx context.Context, db *sql.DB, budget QueryBudget, learning *ProjectionLearning, input io.Reader, output io.Writer) error {
	body, err := io.ReadAll(io.LimitReader(input, readerRequestBytes+1))
	if err != nil {
		return err
	}
	if len(body) > readerRequestBytes {
		return ErrQueryBudget
	}
	var req readerQueryRequest
	if err = decodeReaderJSON(body, &req); err != nil {
		return err
	}
	if req.Version != readerQueryVersion || !validID(req.Tenant) || !validID(req.Binding) {
		return ErrReaderProtocol
	}
	if err = validateReaderQuery(req.Query); err != nil {
		return err
	}
	phase := time.Now()
	timing, _ := ctx.Value(readerTimingKey{}).(*ReaderTiming)
	var q *QuerySession
	if learning == nil {
		q, err = openQuerySession(ctx, db, req.Tenant, budget)
	} else {
		q, err = openLearningQuerySession(ctx, db, req.Tenant, budget, learning)
	}
	if err != nil {
		return err
	}
	defer q.Close()
	if timing != nil {
		timing.SessionOpenMS = time.Since(phase).Milliseconds()
	}
	if q.binding != req.Binding {
		return ErrFenced
	}
	phase = time.Now()
	result, err := executeReaderQuery(q, req.Query)
	if timing != nil {
		timing.ExecuteMS = time.Since(phase).Milliseconds()
	}
	if err != nil {
		return err
	}
	if err = q.ctx.Err(); err != nil {
		return err
	}
	phase = time.Now()
	if err = q.Close(); err != nil {
		return err
	}
	if timing != nil {
		timing.SessionCloseMS = time.Since(phase).Milliseconds()
		result.Timing = timing
	}
	result.Version, result.RequestHash = readerQueryVersion, records.Hash(body)
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	// The complete envelope has its own cap, in addition to cumulative session
	// accounting. Never silently truncate evidence to fit a transport budget.
	if len(encoded) > min(readerResponseBytes, budget.ResultBytes) {
		return ErrQueryBudget
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	n, err := output.Write(encoded)
	if err == nil && n != len(encoded) {
		return io.ErrShortWrite
	}
	return err
}

func executeReaderQuery(q *QuerySession, plan ReaderQuery) (ReaderQueryResult, error) {
	out := ReaderQueryResult{Scopes: []ScopeEvidence{}, Operations: []ReaderQueryOperationResult{}}
	if plan.Point != nil {
		point, err := q.readPoint(*plan.Point)
		if err != nil {
			return ReaderQueryResult{}, err
		}
		out.Point, out.Usage = &point, q.Usage()
		return out, nil
	}
	scopes := map[string]ScopeEvidence{}
	for _, s := range plan.Scopes {
		var e ScopeEvidence
		var err error
		if s.Selector == nil {
			e, err = q.Inspect(s.IDs)
		} else {
			e, err = q.InspectSelector(s.Selector)
		}
		if err != nil {
			return ReaderQueryResult{}, err
		}
		scopes[s.Alias] = e
		out.Scopes = append(out.Scopes, e)
	}
	fieldID := func(scope, path string) (string, error) {
		for _, f := range scopes[scope].Fields {
			if f.Path == path {
				return f.FieldID, nil
			}
		}
		return "", ErrInvalid
	}
	for _, op := range plan.Operations {
		r := ReaderQueryOperationResult{Kind: op.Kind}
		if op.Kind == "numeric_matches" {
			field, err := fieldID(op.Scope, op.FieldPath)
			if err != nil {
				return ReaderQueryResult{}, err
			}
			r.Matches, err = q.NumericMatches(scopes[op.Scope].ID, field, op.Operator, op.Number)
			if err != nil {
				return ReaderQueryResult{}, err
			}
		} else {
			pairs := make([][2]string, len(op.Keys))
			for i, pair := range op.Keys {
				left, err := fieldID(op.Scope, pair[0])
				if err != nil {
					return ReaderQueryResult{}, err
				}
				right, err := fieldID(op.RightScope, pair[1])
				if err != nil {
					return ReaderQueryResult{}, err
				}
				pairs[i] = [2]string{left, right}
			}
			a, err := q.AssessKeys(scopes[op.Scope].ID, scopes[op.RightScope].ID, pairs)
			if err != nil {
				return ReaderQueryResult{}, err
			}
			r.Assessment = &a
		}
		out.Operations = append(out.Operations, r)
	}
	out.Usage = q.Usage()
	return out, nil
}
