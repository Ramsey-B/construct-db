package authority

import (
	"database/sql"
	"fmt"
	"net/url"

	_ "github.com/duckdb/duckdb-go/v2"
)

// LakeEngineLimits applies before the native database is created, not through
// SET statements after startup. MemoryMB is decimal MB of DuckDB-managed memory,
// not a process RSS limit. The process/container still needs independent limits.
type LakeEngineLimits struct{ Threads, MemoryMB int }

func DefaultLakeEngineLimits() LakeEngineLimits { return LakeEngineLimits{2, 256} }

func lakeEngineDSN(l LakeEngineLimits) (string, error) {
	if l.Threads < 1 || l.Threads > 8 || l.MemoryMB < 16 || l.MemoryMB > 512 {
		return "", ErrInvalid
	}
	q := url.Values{}
	q.Set("threads", fmt.Sprint(l.Threads))
	q.Set("memory_limit", fmt.Sprintf("%dMB", l.MemoryMB))
	// Compiled lake results define their own deterministic ordering. Retaining
	// source insertion order wastes the fixed engine budget on wide bucket joins.
	q.Set("preserve_insertion_order", "false")
	return "?" + q.Encode(), nil
}

// OpenPrivateLakeEngine creates only the private engine. Attaching the catalog
// and credentials remains the caller's responsibility. Never share this engine
// between independent query workers, and close it before releasing its process.
func OpenPrivateLakeEngine(l LakeEngineLimits) (*sql.DB, error) {
	dsn, err := lakeEngineDSN(l)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}
