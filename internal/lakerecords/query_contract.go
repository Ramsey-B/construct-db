package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"sync"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/queryspec"
)

// One immutable contract per engine, not an unbounded per-plan cache.
type queryContractValidator struct {
	mu       sync.Mutex
	spec     string
	contract *queryspec.FieldContract
}

func (v *queryContractValidator) contractFor(spec string) (*queryspec.FieldContract, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.contract != nil && v.spec == spec {
		return v.contract, nil
	}
	var fields []QueryField
	if err := json.Unmarshal([]byte(spec), &fields); err != nil {
		return nil, err
	}
	contract, err := queryspec.NewFieldContract(fields)
	if err != nil {
		return nil, err
	}
	v.spec, v.contract = spec, contract
	return contract, nil
}

func (*queryContractValidator) Config() duckdb.ScalarFuncConfig {
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	boolean, _ := duckdb.NewTypeInfo(duckdb.TYPE_BOOLEAN)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{text, text}, ResultTypeInfo: boolean}
}

func (v *queryContractValidator) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, values []driver.Value) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		contract, err := v.contractFor(values[1].(string))
		if err != nil {
			return nil, err
		}
		return contract.Validate(ctx, []byte(values[0].(string)))
	}}
}

func ensureQueryContractValidator(ctx context.Context, db *sql.DB) error {
	var exists bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM duckdb_functions() WHERE function_name='lake_query_contract')").Scan(&exists); err != nil {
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
	return duckdb.RegisterScalarUDF(conn, "lake_query_contract", &queryContractValidator{})
}
