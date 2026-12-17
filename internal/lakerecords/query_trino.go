package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// TrinoQueryReader uses the existing durable cuts, but never the local-process
// execution owner. Construct only with a qualified coordinator sharing the
// reader's catalog/warehouse. Foreground profile selection remains explicit.
type TrinoQueryReader struct {
	reader *QueryReader
	client *trino.Client
	origin string
}

func NewTrinoQueryReader(reader *QueryReader, client *trino.Client) (*TrinoQueryReader, error) {
	origin, ok := client.QueuedRegistrationOrigin()
	if !ok || reader == nil || !reader.protectCuts || reader.admission == nil || reader.admission.control == nil || reader.admission.store == nil {
		return nil, ErrQueryCut
	}
	return &TrinoQueryReader{reader: reader, client: client, origin: origin}, nil
}

// Execute never waits for metadata catch-up or switches to a newer snapshot.
// It returns no partial answer. Schema drift has the same retryable error as
// DuckDB; integrity/coverage/remote failures are not schema-refresh requests.
func (r *TrinoQueryReader) Execute(ctx context.Context, cut QueryCut, catalog QueryCatalog, plan QueryPlan, limits QueryLimits) (out QueryResult, err error) {
	result, err := r.execute(ctx, cut, catalog, plan, limits, nil)
	return result.answer, err
}

func (r *TrinoQueryReader) ExecuteRecordPage(ctx context.Context, cut QueryCut, catalog QueryCatalog, plan QueryPlan, window queryspec.RecordPageRequest) (QueryRecordPage, error) {
	if err := window.Validate(plan); err != nil {
		return QueryRecordPage{}, err
	}
	result, err := r.execute(ctx, cut, catalog, plan, QueryLimits(window.Limits), &window)
	return result.page, err
}

type trinoReadOutput struct {
	answer   QueryResult
	page     QueryRecordPage
	prepared bool
}

func (r *TrinoQueryReader) execute(ctx context.Context, cut QueryCut, catalog QueryCatalog, plan QueryPlan, limits QueryLimits, window *queryspec.RecordPageRequest) (trinoReadOutput, error) {
	out, err := r.executeSources(ctx, cut, catalog, plan, limits, window, true)
	// Incomplete materialization is not corrupt evidence or schema drift. Retry
	// at most once on the SAME protected raw cut, without another model call.
	if out.prepared && errors.Is(err, ErrQueryCoverage) && ctx.Err() == nil {
		return r.executeSources(ctx, cut, catalog, plan, limits, window, false)
	}
	return out, err
}

func (r *TrinoQueryReader) executeSources(ctx context.Context, cut QueryCut, catalog QueryCatalog, plan QueryPlan, limits QueryLimits, window *queryspec.RecordPageRequest, allowPrepared bool) (out trinoReadOutput, err error) {
	if err = r.reader.lifetime.enter(); err != nil {
		return out, err
	}
	defer r.reader.lifetime.active.Done()
	if cut.reader != r.reader || catalog.Tenant != cut.tenant || len(cut.tables) < 1 || len(cut.tables) > queryspec.MaxTreeCollections {
		return out, ErrQueryCut
	}
	cut, err = r.reader.withPublishedFieldContracts(ctx, cut)
	if err != nil {
		return out, err
	}
	if allowPrepared {
		cut, err = r.reader.withPostingSelections(ctx, cut, catalog, plan)
		if err != nil {
			return out, err
		}
	}
	prefix := strings.Split(r.reader.admission.store.prefix, ".")
	if len(prefix) != 2 {
		return out, ErrQueryCut
	}
	in := trino.QueryInput{Catalog: catalog, Sources: map[string]trino.QuerySource{}}
	prepared := map[string]projectionRegistration{}
	var selectionUse string
	defer func() {
		if selectionUse != "" {
			err = errors.Join(err, r.reader.finishCutExecution(cut, selectionUse))
		}
	}()
	for name, snapshot := range cut.tables {
		if !validSnapshot(snapshot) {
			return out, ErrQueryCut
		}
		table, e := tableName(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: name})
		if e != nil {
			return out, e
		}
		source := trino.QuerySource{Table: trino.TableName{Catalog: prefix[0], Schema: prefix[1], Table: table}, SnapshotID: snapshot.SnapshotID, TableUUID: snapshot.TableUUID}
		source.Selection = snapshot.selection
		if allowPrepared {
			var binding *projectionRegistration
			source.Prepared, binding, e = r.lookupPrepared(ctx, cut, name, source.Table)
			if e != nil {
				return out, e
			}
			if binding != nil {
				prepared[name] = *binding
				ids, selected := snapshot.selection.RecordsForQuery(cut.tenant, name, plan, catalog, selectionCuts(cut))
				if selected {
					if selectionUse == "" {
						selectionUse, e = r.reader.beginCutExecution(ctx, cut)
						if e != nil {
							return out, e
						}
					}
					groups, routed, routeErr := r.reader.admission.selectedProjectionFileGroups(ctx, snapshot, cut.tenant, name, ids)
					if routeErr != nil {
						return out, routeErr
					}
					if routed {
						files := make([]queryspec.SelectedArtifactFile, len(groups))
						for i, group := range groups {
							files[i] = queryspec.SelectedArtifactFile{Location: group.location, IDs: group.ids}
						}
						source.Prepared.FileSelection, e = queryspec.NewPreparedFileSelection(snapshot.publication, ids, files)
						if e != nil {
							return out, e
						}
					}
				}
			}
		}
		in.Sources[name] = source
	}
	var program trino.QueryProgram
	if window == nil {
		program, err = trino.CompileQuery(in, plan, queryspec.Limits(limits))
	} else {
		program, err = trino.CompileRecordPage(in, plan, *window)
	}
	if err != nil {
		return out, err
	}
	out.prepared = len(program.PreparedCollections) > 0
	wire, err := json.Marshal(struct {
		Input     trino.QueryInput
		Snapshots []QuerySnapshot
		Plan      QueryPlan
		Limits    QueryLimits
		Window    *queryspec.RecordPageRequest
	}{in, cut.Snapshots(), plan, limits, window})
	if err != nil {
		return out, err
	}
	use, err := r.reader.beginTrinoQuery(ctx, cut, r.origin, hashString(string(wire)))
	if err != nil {
		return out, err
	}
	defer func() {
		// Cancellation is not read completion. Unknown cleanup keeps durable
		// holds for RunRecovery, including after a successful verified answer.
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = use.a.retireTrinoQuery(cleanup, r.origin, use.id, r.client.RetireRegistered)
	}()
	verifyIdentity := func() error {
		for _, c := range cut.Snapshots() {
			s, e := r.reader.load(ctx, in.Sources[c.Collection].Table.Table)
			if e != nil {
				return e
			}
			if !validSnapshot(s) || s.TableUUID != c.TableUUID {
				return ErrQueryCut
			}
		}
		for _, name := range program.PreparedCollections {
			if err := r.verifyPrepared(ctx, prepared[name]); err != nil {
				return err
			}
		}
		return nil
	}
	if err = verifyIdentity(); err != nil {
		return out, err
	}
	query := func(statement string) (trino.Result, error) {
		if e := use.begin(ctx, statement); e != nil {
			return trino.Result{}, e
		}
		result, e := r.client.QueryRegistered(ctx, statement, func(registration trino.QueryRegistration) error { return use.observe(ctx, registration) })
		observeQueryStatement(ctx, result.ID, e)
		use.ordinal++
		return result, e
	}
	for _, phase := range []struct {
		statements []string
		failure    error
	}{
		{program.Integrity, ErrEvidence}, {program.Coverage, ErrQueryCoverage}, {program.Contracts, ErrQuerySchemaChanged}, {program.Transforms, ErrEvidence},
	} {
		for _, statement := range phase.statements {
			result, e := query(statement)
			if e != nil {
				return out, e
			}
			if result.Stats.State != "FINISHED" || len(result.Columns) != 1 || result.Columns[0].Type != "bigint" || len(result.Rows) != 1 || len(result.Rows[0]) != 1 {
				return out, ErrEvidence
			}
			n, e := strconv.ParseInt(string(result.Rows[0][0]), 10, 64)
			if e != nil || n < 0 {
				return out, ErrEvidence
			}
			if n != 0 {
				return out, phase.failure
			}
		}
	}
	summary, err := query(program.Summary)
	if err != nil {
		return out, err
	}
	statement, err := program.PayloadSQL(summary)
	if err != nil {
		return out, trinoOutputError(err)
	}
	var payload *trino.Result
	if statement != "" {
		result, e := query(statement)
		if e != nil {
			return out, e
		}
		payload = &result
	}
	if err = verifyIdentity(); err != nil {
		return out, err
	}
	strategy := "trino_raw_snapshot_v1"
	if len(program.PreparedCollections) > 0 {
		strategy = "trino_prepared_snapshot_v1"
	}
	if window != nil {
		decoded, err := program.DecodeRecordPage(summary, payload)
		if err != nil {
			return out, trinoOutputError(err)
		}
		out.page = QueryRecordPage{RecordPageInfo: decoded.RecordPageInfo, Records: decoded.Records, Snapshots: cut.Snapshots(), Strategy: strategy}
	} else {
		decoded, err := program.DecodeOutput(summary, payload)
		if err != nil {
			return out, trinoOutputError(err)
		}
		out.answer = QueryResult{Complete: true, Count: decoded.Count, Sum: decoded.Sum, Records: decoded.Records, Groups: decoded.Groups, Snapshots: cut.Snapshots(), Strategy: strategy}
	}
	return out, nil
}

func trinoOutputError(err error) error {
	if errors.Is(err, trino.ErrQueryOutputBudget) {
		return errors.Join(ErrQueryBudget, err)
	}
	return errors.Join(ErrEvidence, err)
}

// Recover checks bounded metadata only. Deadlines authorize fencing, NEVER
// source release. A missing coordinator/history or nonfinal task keeps holds.
// Fair next_check ordering prevents one unknown old query starving later jobs.
func (r *TrinoQueryReader) Recover(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 128 {
		return 0, ErrQueryPlan
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	a := r.reader.admission
	rows, err := a.control.QueryContext(ctx, `SELECT id FROM lake_admission.trino_query_executions WHERE namespace=$1 AND origin=$2 AND state<>'closed' AND (state='closing' OR deadline<=clock_timestamp()) AND next_check<=clock_timestamp() ORDER BY next_check,id LIMIT $3`, a.namespace, r.origin, limit)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	var failures []error
	done := 0
	for _, id := range ids {
		_, e := a.control.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET next_check=clock_timestamp()+interval '1 second' WHERE namespace=$1 AND id=$2 AND origin=$3`, a.namespace, id, r.origin)
		if e == nil {
			e = a.retireTrinoQuery(ctx, r.origin, id, r.client.RetireRegistered)
		}
		if e != nil {
			failures = append(failures, e)
		} else {
			done++
		}
	}
	failures = append(failures, r.pruneClosed(ctx, limit))
	return done, errors.Join(failures...)
}

// RunRecovery starts immediately, then periodically reconciles crashed and
// canceled reads. Hosts must run it for the lifetime of this foreground profile;
// it does not depend on user-triggered requests or a local worker's PID.
func (r *TrinoQueryReader) RunRecovery(ctx context.Context, interval time.Duration, observe func(int, error)) error {
	if interval < 20*time.Millisecond || interval > time.Minute {
		return ErrQueryPlan
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		turn, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := r.Recover(turn, 16)
		cancel()
		if observe != nil {
			observe(n, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
