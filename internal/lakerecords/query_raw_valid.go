package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"unicode/utf8"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// Check every original byte, not the narrowed query document. Combining these
// checks transfers one BLOB into Go and uses the standard library's accelerated
// SHA256. Syntax/UTF8 semantics are identical to the separate JSON validator.
// No validation result survives this row or is trusted across source cuts.
type queryRawValidator struct{}

func (*queryRawValidator) Config() duckdb.ScalarFuncConfig {
	blob, _ := duckdb.NewTypeInfo(duckdb.TYPE_BLOB)
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	boolean, _ := duckdb.NewTypeInfo(duckdb.TYPE_BOOLEAN)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{blob, text, boolean}, ResultTypeInfo: boolean}
}

func (*queryRawValidator) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, values []driver.Value) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return validQueryRaw(ctx, values[0].([]byte), values[1].(string), values[2].(bool))
	}}
}

func validQueryRaw(ctx context.Context, raw []byte, expected string, deleted bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	hash := sha256.Sum256(raw)
	var digest [64]byte
	hex.Encode(digest[:], hash[:])
	if string(digest[:]) != expected {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if deleted {
		return len(raw) == 0, nil
	}
	return utf8.Valid(raw) && json.Valid(raw), nil
}

func ensureQueryRawValidator(ctx context.Context, db *sql.DB) error {
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM duckdb_functions() WHERE function_name='lake_raw_valid')`).Scan(&exists); err != nil {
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
	return duckdb.RegisterScalarUDF(conn, "lake_raw_valid", &queryRawValidator{})
}

// Page verification needs the digest itself before the compact proof join.
// Hash original bytes without parsing/normalizing them or retaining row data.
// The same standard-library SHA256 is already used by raw validation/hydration.
type queryRawDigest struct{}

func (*queryRawDigest) Config() duckdb.ScalarFuncConfig {
	blob, _ := duckdb.NewTypeInfo(duckdb.TYPE_BLOB)
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{blob}, ResultTypeInfo: text, SpecialNullHandling: true}
}

func (*queryRawDigest) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, values []driver.Value) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if values[0] == nil {
			return nil, nil
		}
		h := sha256.Sum256(values[0].([]byte))
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var digest [64]byte
		hex.Encode(digest[:], h[:])
		return string(digest[:]), nil
	}}
}

func ensureQueryRawDigest(ctx context.Context, db *sql.DB) error {
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM duckdb_functions() WHERE function_name='lake_raw_sha256')`).Scan(&exists); err != nil {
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
	return duckdb.RegisterScalarUDF(conn, "lake_raw_sha256", &queryRawDigest{})
}
