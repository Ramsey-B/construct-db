package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
)

func subtreeStageColumns(p scalarProjection) string {
	return "tenant_id,collection_id,record_id,revision,operation_id,deleted,content_hash,projection_complete," + p.Alias + " AS doc," + p.Alias + "_s," + p.Alias + "_h"
}

// Only compiler-selected compact columns are staged; never raw records. Missing
// coverage selects the existing whole-source raw path. A positive decision is
// not authorization: the normal guards still validate every staged identity,
// duplicate, revision/value proof and required type before matching.
func prepareSubtreeCoverage(ctx context.Context, db *sql.DB, p projectionProbe, owner *querySQL) (string, bool, error) {
	if hasTypedArtifact(p.snapshot) {
		ready, err := probeProjectionCoverage(ctx, db, []projectionProbe{p})
		return "", ready[p.side], err
	}
	return stageSubtreeCoverage(ctx, db, p, "iceberg_scan($1,snapshot_from_id:=$2)", []any{p.snapshot.MetadataLocation, p.snapshot.SnapshotID}, owner)
}

func stageSubtreeCoverage(ctx context.Context, db *sql.DB, p projectionProbe, source string, args []any, owner *querySQL) (string, bool, error) {
	name := fmt.Sprintf("lake_query_stage_%d", queryStageSequence.Add(1))
	table := "temp.main." + name
	owner.stagedSources[p.side] = table // Own cleanup even if cancellation follows CTAS.
	end := queryPhase(ctx, "projection_stage", -1)
	err := executeQueryStage(ctx, db, querySourceCheck{text: "CREATE TEMP TABLE " + name + " AS SELECT " + subtreeStageColumns(p.columns[0]) + " FROM " + source, args: args})
	end()
	if err != nil {
		return "", false, err
	}
	var missing int64
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE NOT deleted AND ("+projectionMissing(p.columns, p.validateTypes)+")").Scan(&missing); err != nil {
		return "", false, err
	}
	if missing != 0 {
		// Release compact memory before the raw fallback; never hold both source
		// populations just because the first row lacked projection coverage.
		if _, err = db.ExecContext(ctx, "DROP TABLE "+table); err != nil {
			return "", false, err
		}
		delete(owner.stagedSources, p.side)
		return "", false, nil
	}
	return table, true, nil
}

// An all-covered side can use one immutable subtree group. A pinned probe omits
// the raw scan only when every live row is covered. Mixed populations retain the
// qualified whole-source raw path for now; no partial population is discarded.
func (q *querySQL) subtreeSourceChecks(side, source, tenant, col string, fields []QueryField, snapshot TableSnapshot, ready bool, validateTypes bool) (string, bool, error) {
	var selected *scalarProjection
	for i := range snapshot.projections {
		if snapshot.projections[i].CoversSubtree(fields) {
			selected = &snapshot.projections[i]
			break
		}
	}
	if selected == nil {
		return "", false, nil
	}
	p := *selected
	q.probes = append(q.probes, projectionProbe{side: side, snapshot: snapshot, columns: []scalarProjection{p}})
	if !ready {
		return "", false, nil
	}
	v, st, h := p.Alias, p.Alias+"_s", p.Alias+"_h"
	scope := side + "_subtree_scope"
	identity := `tenant_id IS DISTINCT FROM ` + tenant + ` OR collection_id IS DISTINCT FROM ` + col + ` OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR content_hash IS NULL OR NOT regexp_full_match(content_hash,'[0-9a-f]{64}') OR projection_complete IS DISTINCT FROM false`
	bad := "(deleted AND (" + v + " IS NOT NULL OR " + st + " IS NOT NULL OR " + h + " IS NOT NULL)) OR (NOT deleted AND (" + st + " IS DISTINCT FROM 4 OR " + v + " IS NULL OR octet_length(encode(" + v + "))>" + fmt.Sprint(maxSubtreeBytes) + " OR " + h + " IS DISTINCT FROM " + q.projectionProof(p, "") + "))"
	// Read compact bytes and proof columns once into an execution-local stage.
	// Validate every staged row before parsing/matching; never stage raw payloads
	// or filter away bad rows. The stage is dropped on success/error/cancellation.
	table := q.projectionStages[side]
	if table == "" {
		name := fmt.Sprintf("lake_query_stage_%d", queryStageSequence.Add(1))
		table = "temp.main." + name
		statement := "CREATE TEMP TABLE " + name + " AS SELECT " + subtreeStageColumns(p) + " FROM " + source
		check, err := bindQueryStatement(statement, q.args)
		if err != nil {
			return "", false, err
		}
		check.stage = true
		q.checks = append(q.checks, check)
	}
	if q.stagedSources == nil {
		q.stagedSources = map[string]string{}
	}
	q.stagedSources[side] = table
	q.subtreeProjected = true
	guard, err := q.sourceChecks([]string{scope + " AS NOT MATERIALIZED (SELECT *,doc AS " + v + " FROM " + table + ")"}, []string{"SELECT count(*)-count(DISTINCT record_id)+count(*) FILTER(WHERE " + identity + " OR " + bad + ") blocked FROM " + scope})
	if err != nil {
		return "", false, err
	}
	if validateTypes {
		base := side + "_subtree_contract"
		contract, err := q.schemaContractGuard(base, fields)
		if err != nil {
			return "", false, err
		}
		if _, err = q.sourceChecks([]string{base + " AS (SELECT doc j FROM " + table + " WHERE NOT deleted)"}, []string{contract}); err != nil {
			return "", false, err
		}
	}
	return guard, true, nil
}
