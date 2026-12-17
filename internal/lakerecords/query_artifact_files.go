package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

// On a multi-file projection every row belongs to the same scope. Pushing
// the three scope checks down independently causes DuckDB to fetch tiny
// column ranges before reading the projected data. Compare them together
// so the reader can coalesce adjacent ranges. Keep business predicates and
// record ID filters separate for pruning. All three checks still apply.
func preparedRowScope(s TableSnapshot, tenant, collection string) string {
	if a := s.projectionArtifact; a != nil && a.FileCount > 1 && s.selectionIDs == nil {
		return "row(tenant_id,collection_id,deleted) IS NOT DISTINCT FROM row(" + tenant + "," + collection + ",false)"
	}
	return "NOT deleted AND tenant_id=" + tenant + " AND collection_id=" + collection
}

// File names stay in the engine, not a collection-sized Go slice or cursor.
// Native Parquet binding still has a metadata cost proportional to selected
// files; this is not an assertion of constant-memory engine file planning.
func prepareArtifactFiles(ctx context.Context, db *sql.DB, a projectionArtifact, owner *querySQL) (string, error) {
	if a.FileCount < 1 || a.FilesHash == "" {
		return "", ErrEvidence
	}
	name := fmt.Sprintf("lake_artifact_manifest_%d", queryStageSequence.Add(1))
	table := "temp.main." + name
	owner.stagedTables = append(owner.stagedTables, table)
	if _, err := db.ExecContext(ctx, "CREATE TEMP TABLE "+name+" AS SELECT * FROM read_parquet(?)", a.Location); err != nil {
		return "", err
	}
	var count, ordinals, units, files, low, high, rows, invalid int64
	var tail string
	err := db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT ordinal),count(DISTINCT unit_id),count(DISTINCT location),
coalesce(min(ordinal),0),coalesce(max(ordinal),0),coalesce(sum(row_count),0),
count(*) FILTER(WHERE ordinal IS NULL OR row_count IS NULL OR row_count<0 OR
unit_id IS NULL OR NOT regexp_full_match(unit_id,'[0-9a-f]{64}') OR
unit_version IS NULL OR NOT regexp_full_match(unit_version,'[0-9a-f]{64}') OR
location IS NULL OR length(location)=0 OR length(location)>8192 OR location=? OR
prefix IS DISTINCT FROM sha256(previous || chr(10) || unit_id || chr(10) || unit_version || chr(10) || location || chr(10) || CAST(row_count AS VARCHAR))),
coalesce(arg_max(prefix,ordinal),'') FROM (
 SELECT *,lag(prefix,1,?) OVER(ORDER BY ordinal) previous FROM `+table+`)`, a.Location, queryspec.ArtifactFilesSeed(a)).Scan(&count, &ordinals, &units, &files, &low, &high, &rows, &invalid, &tail)
	if err != nil {
		return "", err
	}
	if count != a.FileCount || ordinals != count || units != count || files != count || low != 1 || high != count || rows != a.RowCount || invalid != 0 || tail != a.FilesHash {
		return "", ErrEvidence
	}
	variable := name + "_files"
	owner.stagedVariables = append(owner.stagedVariables, variable)
	_, err = db.ExecContext(ctx, "SET VARIABLE "+variable+" = (SELECT list(location ORDER BY ordinal) FROM "+table+")")
	return variable, err
}

func artifactReadSource(snapshot TableSnapshot, bind func(any) string) string {
	if snapshot.selectionIDs != nil && len(snapshot.artifactFileSelections) > 0 {
		var branches []string
		for _, group := range snapshot.artifactFileSelections {
			branches = append(branches, "SELECT * FROM read_parquet("+bind(group.location)+") WHERE TRUE"+selectionPredicate(group.ids, bind))
		}
		return "(" + strings.Join(branches, " UNION ALL ") + ")"
	}
	if snapshot.projectionArtifact.FileCount != 0 {
		if snapshot.artifactFilesVariable == "" {
			return "" // Must be prepared inside the protected execution first.
		}
		return "read_parquet(getvariable('" + snapshot.artifactFilesVariable + "'))"
	}
	return "read_parquet(" + bind(snapshot.projectionArtifact.Location) + ")"
}
