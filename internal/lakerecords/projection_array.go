package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"jsonstorage/internal/queryspec"
)

func (q *querySQL) typedProjectionProof(p scalarProjection) string {
	wire, _ := json.Marshal(p)
	return "sha256(to_json(struct_pack(domain:=" + q.param(queryspec.TypedArtifactVersion) + ",field:=" + q.param(string(wire)) + ",tenant:=tenant_id,collection:=collection_id,id:=record_id,revision:=revision,operation:=operation_id,digest:=content_hash,state:=" + p.Alias + "_s,value:=" + p.Alias + "_t)))"
}

// Reuse the existing single-object ownership/publication/pin/reclamation
// lifecycle. This changes the contents of array-capable artifacts, not that
// lifecycle. Multi-file publication and unchanged-source reuse remain separate.
func writeTypedArtifact(ctx context.Context, db *sql.DB, source string, args []any, location string, layout []scalarProjection, binding ...projectionSourceBinding) (rows int64, resultErr error) {
	if !queryspec.ValidProjectionLayout(layout) || queryspec.ArtifactVersionFor(layout) != queryspec.TypedArtifactVersion || location == "" {
		return 0, ErrEvidence
	}
	// Validate identity and scalar/compact proofs before transforming/re-signing.
	// The old subtree-only validator is replaced by the shared writer boundary.
	table, expected, cleanup, err := stageProjectionArtifact(ctx, db, source, args, layout, binding...)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, cleanup()) }()
	for _, p := range layout {
		if p.Type == subtreeProjectionType {
			if err := ensureTypedProjectionConverter(ctx, db, p); err != nil {
				return 0, err
			}
		}
	}
	selectSQL, selectArgs, err := typedArtifactSelect(table, layout)
	if err != nil {
		return 0, err
	}
	statement := "COPY (" + selectSQL + " ORDER BY record_id) TO '" + strings.ReplaceAll(location, "'", "''") + "' (" + projectionParquetOptions + ")"
	if err := db.QueryRowContext(ctx, statement, selectArgs...).Scan(&rows); err != nil {
		return 0, withBackgroundStage("projection_artifact_write", err)
	}
	if rows != expected {
		return 0, ErrEvidence
	}
	return rows, nil
}

func typedArtifactSelect(table string, layout []scalarProjection) (string, []any, error) {
	q := querySQL{}
	values := queryspec.ScalarArtifactColumns(layout)
	output := append([]string(nil), values...)
	for _, p := range layout {
		if p.Type != subtreeProjectionType {
			continue
		}
		value := typedProjectionFunction(p) + "(" + p.Alias + ")"
		values = append(values, p.Alias+"_s", "CASE WHEN NOT deleted AND "+p.Alias+"_s=4 THEN "+value+" END "+p.Alias+"_t")
		output = append(output, p.Alias+"_s", p.Alias+"_t", "CASE WHEN NOT deleted AND "+p.Alias+"_s IS NOT NULL THEN "+q.typedProjectionProof(p)+" END "+p.Alias+"_h")
	}
	return "WITH prepared AS (SELECT " + strings.Join(values, ",") + " FROM " + table + ") SELECT " + strings.Join(output, ",") + " FROM prepared", q.args, nil
}
