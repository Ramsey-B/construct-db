package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// projectionBackfillSource converts one immutable raw Iceberg source unit into
// the ordinary projection-column contract. It is background preparation, never
// ingestion or foreground query work. The raw stage is local and bounded by one
// source data file; callers remove it before advancing the durable unit cursor.
//
// lake_query_stage validates the exact raw digest and JSON syntax before pruning.
// Complete, identity-bound record evidence authorizes projection states. Older or
// incomplete evidence produces state 0, which remains an exact raw-fallback row;
// it is never upgraded into apparently complete typed evidence.
func projectionBackfillSource(ctx context.Context, db *sql.DB, source string, sourceArgs []any, layout []scalarProjection) (string, []any, func() error, error) {
	if db == nil || !queryspec.ValidProjectionLayout(layout) || len(layout) == 0 {
		return "", nil, nil, ErrEvidence
	}
	if err := ensureQueryStager(ctx, db); err != nil {
		return "", nil, nil, err
	}
	name := fmt.Sprintf("lake_projection_backfill_%d", queryStageSequence.Add(1))
	table := "temp.main." + name
	narrowed, projected := name+"_narrowed", name+"_projected"
	stage := "CREATE TEMP TABLE " + name + " AS SELECT tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete FROM " + source
	if err := executeQueryStage(ctx, db, querySourceCheck{text: stage, args: sourceArgs}); err != nil {
		return "", nil, nil, err
	}
	cleanup := func() error {
		clean, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := db.ExecContext(clean, "DROP TABLE IF EXISTS "+table+"; DROP TABLE IF EXISTS temp.main."+narrowed+"; DROP TABLE IF EXISTS temp.main."+projected)
		return err
	}
	fail := func(err error) (string, []any, func() error, error) {
		return "", nil, nil, errors.Join(err, cleanup())
	}

	var scalars []QueryField
	for _, p := range layout {
		if p.Type == subtreeProjectionType {
			continue
		}
		scalars = append(scalars, p.Field())
	}
	scalarSpec, err := json.Marshal(scalars)
	if err != nil {
		return fail(err)
	}

	stageColumns := append(queryspec.ProjectionIdentityColumns(), queryProfileEvidence+" profile")
	stageColumns = append(stageColumns, "raw_bytes")
	var scalarConverter, sharedDoc string
	scalarDoc := "lake_query_stage(raw_bytes,content_hash,deleted," + bulkSQLLiteral(string(scalarSpec)) + ")"
	if len(scalars) != 0 {
		scalarConverter = scalarBackfillFunction(scalars)
		if err := ensureProjectionConverter(ctx, db, scalarBackfillProjection(scalars), scalarConverter, true); err != nil {
			return fail(err)
		}
	}
	for _, p := range layout {
		if p.Type != subtreeProjectionType {
			continue
		}
		spec, e := json.Marshal(p.Fields)
		if e != nil {
			return fail(e)
		}
		doc := p.Alias + "_doc"
		stageColumns = append(stageColumns, "lake_query_stage(raw_bytes,content_hash,deleted,"+bulkSQLLiteral(string(spec))+") "+doc)
		if sharedDoc == "" && p.CoversSubtree(scalars) {
			sharedDoc = doc
		}
	}
	if scalarConverter != "" && sharedDoc == "" {
		stageColumns = append(stageColumns, scalarConverter+"("+scalarDoc+") scalar_doc")
	}

	// Record evidence versions share the path-ambiguity guarantee used by raw
	// execution. Backfill deliberately requires complete evidence; recoverable
	// partial profiles remain state 0 and continue through the raw path.
	versions := []string{jsonprofile.Version, jsonprofile.CardinalityVersion, jsonprofile.NumericVersion, jsonprofile.LegacyVersion, RecordEvidenceVersion}
	quoted := make([]string, len(versions))
	for i, version := range versions {
		quoted[i] = bulkSQLLiteral(version)
	}
	eligible := `(json_extract_string(profile[1],'') IN (` + strings.Join(quoted, ",") + `)) IS TRUE` +
		` AND json_extract_string(profile[2],'/tenant_id') IS NOT DISTINCT FROM tenant_id` +
		` AND json_extract_string(profile[2],'/collection_id') IS NOT DISTINCT FROM collection_id` +
		` AND json_extract_string(profile[2],'/slice') IS NOT DISTINCT FROM record_id` +
		` AND json_extract_string(profile[2],'/snapshot') IS NOT DISTINCT FROM CAST(revision AS VARCHAR)` +
		` AND profile[3]='true'::JSON`

	q := querySQL{}
	projectedColumns := queryspec.ProjectionIdentityColumns()
	projectedColumns = append(projectedColumns, "raw_bytes")
	scalarIndex := 0
	for _, p := range layout {
		if p.Type == subtreeProjectionType {
			doc := p.Alias + "_doc"
			projectedColumns = append(projectedColumns,
				"CASE WHEN NOT deleted AND "+eligible+" AND "+doc+" IS NOT NULL THEN "+doc+" END "+p.Alias,
				"CASE WHEN deleted THEN NULL WHEN "+eligible+" AND "+doc+" IS NOT NULL THEN 4 ELSE 0 END::INTEGER "+p.Alias+"_s")
			continue
		}
		value := fmt.Sprintf("scalar_doc.f%d_v", scalarIndex)
		typ := fmt.Sprintf("scalar_doc.f%d_s", scalarIndex)
		scalarIndex++
		exact := typ + "=4"
		state := "CASE WHEN deleted THEN NULL WHEN NOT (" + eligible + ") OR scalar_doc IS NULL THEN 0 ELSE " + typ + " END::INTEGER"
		projectedColumns = append(projectedColumns, "CASE WHEN NOT deleted AND "+eligible+" AND "+exact+" THEN "+value+" END "+p.Alias, state+" "+p.Alias+"_s")
	}
	// Finish each transformation before constructing the next physical
	// pipeline. Fusing the raw, narrowed, projected and ancestor stages in
	// one statement retains all intermediates and allocates all expression
	// buffers together, even on a bounded source range.
	if err = executeQueryStage(ctx, db, querySourceCheck{text: "CREATE TEMP TABLE " + narrowed + " AS SELECT " + strings.Join(stageColumns, ",") + " FROM " + table}); err != nil {
		return fail(withBackgroundStage("projection_backfill_narrow", err))
	}
	if _, err = db.ExecContext(ctx, "DROP TABLE "+table); err != nil {
		return fail(err)
	}
	narrowedSource := "temp.main." + narrowed
	if sharedDoc != "" {
		// The compact document includes every scalar path and preserves missing
		// and null. A larger compact group still needs the smaller scalar mask.
		document := fmt.Sprintf("CASE WHEN octet_length(encode(%s))>%d THEN %s ELSE %s END", sharedDoc, maxSubtreeBytes, scalarDoc, sharedDoc)
		narrowedSource = "(SELECT *," + scalarConverter + "(" + document + ") scalar_doc FROM " + narrowedSource + ")"
	}
	if err = executeQueryStage(ctx, db, querySourceCheck{text: "CREATE TEMP TABLE " + projected + " AS SELECT " + strings.Join(projectedColumns, ",") + " FROM " + narrowedSource}); err != nil {
		return fail(withBackgroundStage("projection_backfill_columns", err))
	}
	if _, err = db.ExecContext(ctx, "DROP TABLE temp.main."+narrowed); err != nil {
		return fail(err)
	}

	output := queryspec.ProjectionIdentityColumns()
	output = append(output, "raw_bytes")
	for _, p := range layout {
		output = append(output, p.Alias, p.Alias+"_s", "CASE WHEN NOT deleted THEN "+q.projectionProof(p, "")+" END "+p.Alias+"_h")
	}
	sqlSource := "(SELECT " + strings.Join(output, ",") + " FROM temp.main." + projected + ")"
	return sqlSource, q.args, cleanup, nil
}
