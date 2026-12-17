package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// This version records changed-unit scope/count validation, not a trusted-read
// certificate. Cross-unit identity, read isolation and pruning are separate gates.
const projectionUnitValidationVersion = "source-unit-scope-count-v1"

type projectionSourceBinding struct {
	Collection jsonprofile.Collection
	Rows       *int64                   // nil only for the exact whole-snapshot compatibility path
	Identity   *projectionIdentityRange // populated only after successful staged validation
	Fields     *projectionFieldEvidence // exact stage summary; no raw/format coverage is guessed
}

// Stage one source unit, then validate the exact staged population that COPY
// consumes. No records are materialized in Go. Engine temporary storage can
// spill; the caller drops it before advancing to the next source unit.
//
// This validates stored evidence, not complete coverage: null/uncovered states
// and scalar type-mismatch states remain legal and retain raw query fallback.
// It is NOT a publication certificate. Cross-unit uniqueness, source completeness
// and immutable object/read identity still belong to publication/admission.
func stageProjectionArtifact(ctx context.Context, db *sql.DB, source string, args []any, layout []scalarProjection, binding ...projectionSourceBinding) (table string, rows int64, cleanup func() error, err error) {
	if len(binding) > 1 || len(binding) == 1 && (binding[0].Collection.TenantID == "" || binding[0].Collection.CollectionID == "" || binding[0].Rows != nil && *binding[0].Rows < 0) {
		return "", 0, nil, ErrEvidence
	}
	name := fmt.Sprintf("lake_projection_artifact_stage_%d", queryStageSequence.Add(1))
	table = "temp.main." + name
	owner := querySQL{stagedTables: []string{table}}
	cleanup = func() error { return owner.cleanupStages(db) }
	columns := queryspec.ProjectionIdentityColumns()
	for _, p := range layout {
		columns = append(columns, p.Alias, p.Alias+"_s", p.Alias+"_h")
	}
	selectSQL := "SELECT " + strings.Join(columns, ",") + " FROM " + source
	if len(binding) == 1 && binding[0].Fields != nil {
		selectSQL, err = projectionAncestorStage(ctx, db, source, columns, layout)
		if err != nil {
			return "", 0, nil, err
		}
	}
	if err = executeQueryStage(ctx, db, querySourceCheck{text: "CREATE TEMP TABLE " + name + " AS " + selectSQL, args: args}); err == nil {
		rows, err = validateProjectionArtifactStage(ctx, db, table, layout, binding...)
	} else {
		err = withBackgroundStage("projection_artifact_materialize", err)
	}
	if err == nil && len(binding) == 1 && binding[0].Fields != nil {
		*binding[0].Fields, err = measureProjectionFields(ctx, db, table, layout)
		err = withBackgroundStage("projection_artifact_field_evidence", err)
	}
	if err != nil {
		err = errors.Join(err, cleanup())
		return "", 0, nil, err
	}
	return table, rows, cleanup, nil
}

func validateProjectionArtifactStage(ctx context.Context, db *sql.DB, table string, layout []scalarProjection, binding ...projectionSourceBinding) (int64, error) {
	q := querySQL{}
	bad := []string{`tenant_id IS NULL OR tenant_id='' OR collection_id IS NULL OR collection_id='' OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR content_hash IS NULL OR NOT regexp_full_match(content_hash,'[0-9a-f]{64}') OR projection_complete IS DISTINCT FROM false`}
	if len(binding) == 1 {
		bad = append(bad, "tenant_id IS DISTINCT FROM "+q.param(binding[0].Collection.TenantID)+" OR collection_id IS DISTINCT FROM "+q.param(binding[0].Collection.CollectionID))
	}
	for _, p := range layout {
		v, st, h := p.Alias, p.Alias+"_s", p.Alias+"_h"
		allowed := "0,1,2,3,4"
		shape := ""
		if p.Type == subtreeProjectionType {
			if err := ensureQueryContractValidator(ctx, db); err != nil {
				return 0, err
			}
			allowed = "0,4"
			spec, _ := json.Marshal(p.Fields)
			shape = " OR (" + st + "=4 AND (octet_length(encode(" + v + "))>" + fmt.Sprint(maxSubtreeBytes) + " OR lake_query_contract(" + v + "," + q.param(string(spec)) + ") IS DISTINCT FROM true))"
		}
		bad = append(bad, "(deleted AND ("+v+" IS NOT NULL OR "+st+" IS NOT NULL OR "+h+" IS NOT NULL)) OR (NOT deleted AND (("+st+" IS NULL AND ("+v+" IS NOT NULL OR "+h+" IS NOT NULL)) OR ("+st+" IS NOT NULL AND ("+st+" NOT IN ("+allowed+") OR "+h+" IS DISTINCT FROM "+q.projectionProof(p, "")+" OR ("+st+"=4 AND "+v+" IS NULL) OR ("+st+"<>4 AND "+v+" IS NOT NULL)"+shape+"))))")
	}
	var rows, unique, scopes, invalid int64
	var lower, upper sql.NullString
	var hashAnd, hashOr sql.NullInt64
	// BLOB ordering is byte-exact even if a caller changes string collation.
	// Exact aggregate over the SAME staged IDs as COPY, never a sample or a
	// filename inference. Low bits match the bulk publisher's SHA256 LE contract.
	hash := "(('0x'||substr(sha256(record_id),3,2)||substr(sha256(record_id),1,2))::UINTEGER)"
	statement := "SELECT count(*),count(DISTINCT record_id),count(DISTINCT (tenant_id,collection_id)),count(*) FILTER(WHERE (" + strings.Join(bad, " OR ") + ") IS DISTINCT FROM false),min(encode(record_id)),max(encode(record_id)),bit_and(" + hash + "),bit_or(" + hash + ") FROM " + table
	if err := db.QueryRowContext(ctx, statement, q.args...).Scan(&rows, &unique, &scopes, &invalid, &lower, &upper, &hashAnd, &hashOr); err != nil {
		return 0, fmt.Errorf("projection artifact stage validation: %w", err)
	}
	if invalid != 0 || unique != rows || scopes > 1 {
		return 0, ErrEvidence
	}
	if len(binding) == 1 && binding[0].Rows != nil && rows != *binding[0].Rows {
		return 0, ErrEvidence
	}
	if len(binding) == 1 && binding[0].Identity != nil {
		*binding[0].Identity = projectionIdentityRange{Min: lower.String, Max: upper.String, HashAnd: int(hashAnd.Int64), HashOr: int(hashOr.Int64), HashVersion: projectionHashRangeVersion}
	}
	return rows, nil
}
