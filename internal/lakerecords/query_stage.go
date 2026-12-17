package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// The table is private to one compiled execution on an exclusively held reader.
// Unique compiler-owned names also prevent accidentally reusing a prior query's
// evidence. Nothing in this relation is a durable record or a new authority cut.
var queryStageSequence atomic.Uint64

// Narrow only wide rows. When path coverage has yet to be checked, preserve
// incomplete documents for ambiguity checks. The wide path validates the
// original digest and syntax before dropping unrelated fields.
func (q *querySQL) rawQueryDocument(fields []QueryField, profile string) (string, error) {
	if len(fields) == 0 {
		return "decode(raw_bytes)", nil
	}
	spec, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	q.narrowWideRaw = true
	wide := fmt.Sprintf("octet_length(raw_bytes)>%d", MaxBatchInputBytes)
	if profile != "" {
		wide += " AND (" + profile + ")[3]='true'::JSON"
	}
	return "CASE WHEN " + wide + " THEN lake_query_stage(raw_bytes,content_hash,deleted," +
		q.param(string(spec)) + ") ELSE decode(raw_bytes) END", nil
}

// The stage is an unordered private relation. Avoid buffering source order in
// CTAS, but restore the engine's prior setting before any other operation. The
// reader gate is held throughout; no publisher shares this execution engine.
func executeQueryStage(ctx context.Context, db *sql.DB, check querySourceCheck) (resultErr error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var preserve bool
	if err = conn.QueryRowContext(ctx, "SELECT current_setting('preserve_insertion_order')").Scan(&preserve); err != nil {
		return err
	}
	if preserve {
		// Register restoration before dispatch: a cancelled SET may have applied.
		defer func() {
			restore, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := conn.ExecContext(restore, "SET preserve_insertion_order=true")
			resultErr = errors.Join(resultErr, err)
		}()
		if _, err = conn.ExecContext(ctx, "SET preserve_insertion_order=false"); err != nil {
			return err
		}
	}
	_, err = conn.ExecContext(ctx, check.text, check.args...)
	return err
}

func (q *querySQL) stageRawSource(side, source string, fields []QueryField) (string, error) {
	spec, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	if _, err = queryMaskFor(fields); err != nil {
		return "", err
	}
	if q.rawStageTable == "" {
		name := fmt.Sprintf("lake_query_stage_%d", queryStageSequence.Add(1))
		q.rawStageTable = "temp.main." + name
		q.stagedTables = append(q.stagedTables, q.rawStageTable)
	}
	table := q.rawStageTable
	// CTAS is a streaming sink, not a raw MATERIALIZED CTE. Original bytes only
	// survive one row call. Retain bad rows as evidence; never prefilter a source.
	// Relationship sides share this one statement. UNION ALL preserves every row,
	// while the fixed side discriminator keeps their guards and key spaces apart.
	sideLiteral := strings.ReplaceAll(side, "'", "''")
	selectSQL := "SELECT '" + sideLiteral + "' query_side,tenant_id,collection_id,record_id,revision,operation_id,deleted,content_hash,projection_complete,octet_length(raw_bytes) raw_size,octet_length(profile_json) profile_bytes," + queryProfileEvidence + " profile,lake_query_stage(raw_bytes,content_hash,deleted," + q.param(string(spec)) + ") doc FROM " + source
	q.rawStageInputs = append(q.rawStageInputs, selectSQL)
	statement := "CREATE TEMP TABLE " + strings.TrimPrefix(table, "temp.main.") + " AS " + strings.Join(q.rawStageInputs, " UNION ALL ")
	check, err := bindQueryStatement(statement, q.args)
	if err != nil {
		return "", err
	}
	check.stage = true
	if q.rawStageCheckSet {
		q.checks[q.rawStageCheck] = check
	} else {
		q.rawStageCheck = len(q.checks)
		q.rawStageCheckSet = true
		q.checks = append(q.checks, check)
	}
	if q.stagedSources == nil {
		q.stagedSources = map[string]string{}
	}
	filtered := "(SELECT * EXCLUDE(query_side) FROM " + table + " WHERE query_side='" + sideLiteral + "')"
	q.stagedSources[side] = filtered
	return filtered, nil
}

// A cancellation cannot cancel cleanup. The production caller still holds its
// engine gate and snapshot use here; any cleanup error discards that engine.
func (q querySQL) cleanupStages(db *sql.DB) error {
	if len(q.stagedSources) == 0 && len(q.stagedTables) == 0 && len(q.stagedVariables) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var result error
	for _, name := range q.stagedVariables {
		_, err := db.ExecContext(ctx, "RESET VARIABLE "+name)
		result = errors.Join(result, err)
	}
	tables := append([]string(nil), q.stagedTables...)
	if len(tables) == 0 {
		for _, table := range q.stagedSources {
			tables = append(tables, table)
		}
	}
	seen := map[string]bool{}
	for _, table := range tables {
		if seen[table] {
			continue
		}
		seen[table] = true
		_, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table)
		result = errors.Join(result, err)
	}
	return result
}

// Validate original bytes BEFORE pruning. SQL NULL represents invalid input,
// not a missing field; valid JSON null is the non-NULL string "null". Tombstones
// return an empty string and are independently checked/excluded by the guard.
// Profile/path/type authority is deliberately not inferred from this document.
type queryStager struct{ narrower queryMaskCache }

func (*queryStager) Config() duckdb.ScalarFuncConfig {
	blob, _ := duckdb.NewTypeInfo(duckdb.TYPE_BLOB)
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	boolean, _ := duckdb.NewTypeInfo(duckdb.TYPE_BOOLEAN)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{blob, text, boolean, text}, ResultTypeInfo: text, SpecialNullHandling: true}
}

func (f *queryStager) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, values []driver.Value) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, v := range values {
			if v == nil {
				return nil, nil
			}
		}
		raw, deleted := values[0].([]byte), values[2].(bool)
		valid, err := validQueryRaw(ctx, raw, values[1].(string), deleted)
		if err != nil || !valid {
			return nil, err
		}
		if deleted {
			return "", nil
		}
		mask, err := f.narrower.maskFor(values[3].(string))
		if err != nil {
			return nil, err
		}
		doc, err := mask.pruneContext(ctx, raw)
		if err != nil {
			return nil, err
		}
		return string(doc), nil
	}}
}

func ensureQueryStager(ctx context.Context, db *sql.DB) error {
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM duckdb_functions() WHERE function_name='lake_query_stage')`).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return duckdb.RegisterScalarUDF(conn, "lake_query_stage", &queryStager{})
}
