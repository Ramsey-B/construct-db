package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func selectionCuts(c QueryCut) map[string]queryspec.SelectionCut {
	out := make(map[string]queryspec.SelectionCut, len(c.tables))
	for name, s := range c.tables {
		out[name] = queryspec.SelectionCut{UUID: s.TableUUID, Snapshot: s.SnapshotID}
	}
	return out
}

func selectionUnavailable(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	// A deadline must not hide an independent integrity or cleanup failure in
	// errors.Join. Only a tree consisting entirely of optional failures may fall
	// back. Ordinary wrapping preserves the leaf's classification.
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !selectionUnavailable(ctx, child) {
				return false
			}
		}
		return true
	}
	if cause := errors.Unwrap(err); cause != nil {
		return selectionUnavailable(ctx, cause)
	}
	if errors.Is(err, fieldvalue.ErrIncompleteCoverage) || errors.Is(err, ErrBackpressure) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// DuckDB may return its native interrupt instead of context.DeadlineExceeded.
	// Correlate the typed error with this optional lookup's expired context;
	// an unexplained interrupt or a different engine error remains a failure.
	var native *duckdb.Error
	return errors.Is(ctx.Err(), context.DeadlineExceeded) && errors.As(err, &native) && native != nil && native.Type == duckdb.ErrorTypeInterrupt
}

// Propagate supersets, not matches. One compatible equality component of a
// compound edge is sufficient for safe pruning; the original full tuple and
// shared array witnesses still decide the result. Transforms are not guessed.
// All work shares the seed's two-second deadline. Failed optional hops leave
// already proven selections intact; fanout/bytes never become answer limits.
func (r *QueryReader) propagateSelections(parent, ctx context.Context, cut QueryCut, cat QueryCatalog, plan QueryPlan) (out QueryCut, resultErr error) {
	out = cut
	if plan.Version != queryspec.JoinTreeV1 || len(plan.Relations) == 0 || plan.ValidateShape() != nil {
		return out, nil
	}
	use, err := r.beginCutExecution(ctx, cut)
	if err != nil {
		if parent.Err() != nil {
			return out, parent.Err()
		}
		if selectionUnavailable(ctx, err) {
			return out, nil
		}
		return out, withQueryStage("posting_join_protection", err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, withQueryStage("posting_join_protection_release", r.finishCutExecution(cut, use)))
	}()
	db, release, err := r.queryDBFor(ctx, cut.tenant, "posting_join")
	if err != nil {
		if parent.Err() != nil {
			return out, parent.Err()
		}
		if selectionUnavailable(ctx, err) {
			return out, nil
		}
		return out, withQueryStage("posting_join_engine", err)
	}
	dbHealthy := true
	defer func() { release(dbHealthy && resultErr == nil && ctx.Err() == nil) }()
	attempted := map[string]bool{}
	for progress := true; progress && ctx.Err() == nil; {
		progress = false
		for _, id := range plan.Relations {
			if attempted[id] {
				continue
			}
			rel, ok := cat.Relations[id]
			if !ok || (rel.KeyMode != "" && rel.KeyMode != schemacatalog.ElementTupleV1) {
				continue
			}
			from, to := rel.Left, rel.Right
			if out.tables[from].selection == nil {
				from, to = to, from
			}
			if out.tables[from].selection == nil || out.tables[to].selection != nil {
				continue
			}
			attempted[id] = true
			if !out.tables[to].publishedFor(cut.tenant, to) {
				continue
			}
			ids, ok := out.tables[from].selection.RecordsForQuery(cut.tenant, from, plan, cat, selectionCuts(cut))
			if !ok {
				continue
			}
			for _, pair := range rel.Pairs {
				if pair.LeftTransform != nil || pair.RightTransform != nil {
					continue
				}
				sourceID, targetID := pair.Left, pair.Right
				if from == rel.Right {
					sourceID, targetID = targetID, sourceID
				}
				sf, tf := cat.Collections[from].Fields[sourceID], cat.Collections[to].Fields[targetID]
				if sf.Type != tf.Type || (sf.Type != "string" && sf.Type != "integer") {
					continue
				}
				sid, se := selectionFieldID(cut.tenant, from, sf)
				tid, te := selectionFieldID(cut.tenant, to, tf)
				if se != nil || te != nil || sid != sourceID || tid != targetID {
					continue
				}
				end := queryPhase(ctx, "posting_join_lookup", -1)
				candidates, complete, e := r.joinSelection(ctx, db, out, plan, from, to, ids, sourceID, sf, targetID, tf)
				end()
				if parent.Err() != nil {
					return out, parent.Err()
				}
				if e != nil {
					dbHealthy = false
					if selectionUnavailable(ctx, e) {
						break
					}
					return out, e
				}
				if complete {
					s := out.tables[to]
					s.selection, e = queryspec.NewQueryRecordSelection(cut.tenant, to, plan, cat, selectionCuts(cut), candidates)
					if e != nil {
						return out, withQueryStage("posting_join_admission", e)
					}
					out.tables[to] = s
					queryPhase(ctx, "posting_join_selection_admitted", -1)()
					progress = true
				}
				break // bounded one compatible component per edge
			}
		}
	}
	if parent.Err() != nil {
		return out, parent.Err()
	}
	return out, nil
}

// Equality constraints and join keys use the same element witness in the
// validated join-tree plan. For A.key = literal AND A.key = B.key, B.key
// must equal literal. Reading every selected A record to rediscover that
// value wastes I/O and admits unrelated values from other array members.
func selectedJoinEquality(plan QueryPlan, collection, fieldID string, field QueryField) ([]string, bool) {
	if plan.Version != queryspec.JoinTreeV1 || plan.ValidateShape() != nil || (field.Type != "string" && field.Type != "integer") {
		return nil, false
	}
	for _, pred := range plan.Predicates {
		if pred.Side != collection || pred.Field != fieldID || pred.Op != queryspec.OpEqual {
			continue
		}
		value, err := queryspec.PredicateLiteral(field, pred)
		if err != nil {
			return nil, false
		}
		return []string{fmt.Sprint(value)}, true
	}
	return nil, false
}

func (r *QueryReader) joinSelection(ctx context.Context, db *sql.DB, cut QueryCut, plan QueryPlan, from, to string, ids []string, sourceID string, sf QueryField, targetID string, tf QueryField) (candidates []string, complete bool, resultErr error) {
	if ids == nil {
		return nil, false, nil
	}
	if len(ids) == 0 {
		return []string{}, true, nil
	}
	values, constrained := selectedJoinEquality(plan, from, sourceID, sf)
	if constrained {
		queryPhase(ctx, "posting_join_literal", -1)()
	} else {
		var ok bool
		var err error
		end := queryPhase(ctx, "posting_join_values", -1)
		values, ok, err = readSelectionValues(ctx, db, cut.tenant, from, cut.tables[from], sf, ids, r.admission)
		end()
		if err != nil || !ok {
			return nil, false, withQueryStage("posting_join_values", err)
		}
	}
	if len(values) == 0 {
		return []string{}, true, nil
	}
	for _, value := range values {
		// Posting nomination excludes noise strings. Their absence is not proof
		// of no join match; retain the unpruned query instead.
		if tf.Type == "string" && fieldvalue.KnownNoiseCanonical(value) {
			return nil, false, nil
		}
	}
	scope := fieldvalue.Scope{Tenant: cut.tenant, Namespace: r.admission.namespace, Collection: to}
	raw := cut.tables[to]
	endCapture := queryPhase(ctx, "posting_join_capture", -1)
	index, err := r.admission.captureFieldValueCut(ctx, scope, r.postingReader.load, true, targetID, raw)
	endCapture()
	if err != nil {
		return nil, false, withQueryStage("posting_join_capture", err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, withQueryStage("posting_join_release", r.admission.ReleaseFieldValueCut(context.Background(), index)))
	}()
	if !index.coversRaw(raw) || index.Coverage.DigestKeyID != r.postingReader.DigestKeyID() {
		return nil, false, fieldvalue.ErrIncompleteCoverage
	}
	digests := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		digest, e := r.postingReader.EqualityDigest(cut.tenant, tf.Type, value)
		if e != nil {
			return nil, false, e
		}
		if !seen[digest] {
			seen[digest] = true
			digests = append(digests, digest)
		}
	}
	err = r.admission.UseFieldValueCut(ctx, index, func(ctx context.Context, s TableSnapshot) error {
		var e error
		end := queryPhase(ctx, "posting_join_scan", -1)
		candidates, complete, e = readPostingSelections(ctx, db, s, scope, targetID, tf.Type, digests, index.Coverage.DigestKeyID)
		end()
		return withQueryStage("posting_join_scan", e)
	})
	return candidates, complete, withQueryStage("posting_join_use", err)
}

// Read only the selected IDs' native typed join column, not the collection's
// entire record-posting table. Missing publication/field proof cannot authorize
// a partial value set. Caller owns a durable raw/artifact execution use.
func readSelectionValues(ctx context.Context, db *sql.DB, tenant, col string, s TableSnapshot, f QueryField, ids []string, admission *Admission) (values []string, complete bool, resultErr error) {
	if ids == nil || !s.publishedFor(tenant, col) || s.projectionArtifact == nil {
		return nil, false, nil
	}
	if len(ids) == 0 {
		return []string{}, true, nil
	}
	q := querySQL{}
	defer func() { resultErr = errors.Join(resultErr, q.cleanupStages(db)) }()
	if s.projectionArtifact.FileCount > 0 && s.artifactFilesVariable == "" {
		var err error
		var routed bool
		if s.fieldContracts.Covers(*s.projectionArtifact, s.projections, []QueryField{f}) {
			s.artifactFilesVariable, s.artifactFileSelections, routed, err = admission.prepareSelectedArtifactFiles(ctx, db, s, tenant, col, ids, &q)
		}
		if err == nil && !routed {
			s.artifactFilesVariable, err = prepareArtifactFiles(ctx, db, *s.projectionArtifact, &q)
		}
		if err != nil {
			return nil, false, err
		}
	}
	s.selectionIDs = ids
	source := artifactReadSource(s, q.param)
	ctes, guards, ok, err := q.projectedSide("selected", source, q.param(tenant), q.param(col), []QueryField{f}, s, true, true, s.projectionArtifact.RowCount, true)
	if err != nil || !ok || len(guards) != 0 {
		return nil, false, err
	}
	from, base := "selected_base b", "b.j"
	chain, err := f.ArrayChain()
	if err != nil {
		return nil, false, err
	}
	if len(chain) > 0 {
		p, ok := q.preparedArrays["selected_base"]
		if !ok {
			return nil, false, nil
		}
		from, err = q.preparedArrayFrom("selected_base", p, chain, []QueryField{f})
		if err != nil {
			return nil, false, err
		}
		base = fmt.Sprintf("b.ae%d", len(chain)-1)
	}
	v, typ, err := q.value(base, f)
	if err != nil {
		return nil, false, err
	}
	want := map[string]string{"string": "VARCHAR", "integer": "BIGINT"}[f.Type]
	if want == "" {
		return nil, false, nil
	}
	statement := "WITH " + strings.Join(ctes, ",") + " SELECT CASE WHEN octet_length(encode(CAST(" + v + " AS VARCHAR)))<=4096 THEN CAST(" + v + " AS VARCHAR) END FROM " + from + " WHERE " + typ + "='" + want + "' LIMIT " + fmt.Sprint(queryspec.MaxSelectionRecords+1)
	bound, err := bindQueryStatement(statement, q.args)
	if err != nil {
		return nil, false, err
	}
	rows, err := db.QueryContext(ctx, bound.text, bound.args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var v sql.NullString
		if err = rows.Scan(&v); err != nil {
			return nil, false, err
		}
		if !v.Valid {
			return nil, false, nil
		}
		values = append(values, v.String)
		n += len(v.String)
		if len(values) > queryspec.MaxSelectionRecords || n > queryspec.MaxSelectionBytes {
			return nil, false, nil
		}
	}
	if err = rows.Err(); err != nil {
		return nil, false, err
	}
	return values, true, nil
}
