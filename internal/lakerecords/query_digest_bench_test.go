package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"strings"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// Isolate native SHA256 from JSON validation and bucket I/O. The independent
// implementation remains test-only until measured against the native function.
type benchDigest struct{}

func (*benchDigest) Config() duckdb.ScalarFuncConfig {
	blob, _ := duckdb.NewTypeInfo(duckdb.TYPE_BLOB)
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	boolean, _ := duckdb.NewTypeInfo(duckdb.TYPE_BOOLEAN)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{blob, text}, ResultTypeInfo: boolean}
}

func (*benchDigest) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, v []driver.Value) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h := sha256.Sum256(v[0].([]byte))
		var encoded [64]byte
		hex.Encode(encoded[:], h[:])
		return string(encoded[:]) == v[1].(string), nil
	}}
}

func BenchmarkQueryDigest(b *testing.B) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("SET threads=2; SET memory_limit='256MB'; CREATE TABLE data(raw BLOB,digest VARCHAR)"); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		raw := []byte(`{"payload":"` + strings.Repeat(string(rune('a'+i%26)), 65536) + `"}`)
		h := sha256.Sum256(raw)
		if _, err := db.Exec("INSERT INTO data VALUES(?,?)", raw, hex.EncodeToString(h[:])); err != nil {
			b.Fatal(err)
		}
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	err = duckdb.RegisterScalarUDF(conn, "bench_digest", &benchDigest{})
	conn.Close()
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct{ name, expression string }{{"native", "digest=sha256(raw)"}, {"go", "bench_digest(raw,digest)"}} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(64 * 65536)
			for i := 0; i < b.N; i++ {
				var n int
				if err := db.QueryRow("SELECT count(*) FILTER(WHERE " + tc.expression + ") FROM data").Scan(&n); err != nil || n != 64 {
					b.Fatal(n, err)
				}
			}
		})
	}
}
