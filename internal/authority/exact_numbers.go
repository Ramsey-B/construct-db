package authority

import (
	"context"
	"database/sql"
	"encoding/json"

	"jsonstorage/internal/records"
)

// ExactNumberLimits bound selected raw payload and returned cell bytes, not the
// lake's physical scan I/O or the Go heap. A caller must additionally set a query
// deadline/admission budget. This fallback is for small resolved candidate sets.
type ExactNumberLimits struct {
	MaxRecords int
	MaxBytes   int
	MaxCells   int
}

type ExactNumberRecord struct {
	ID       string              `json:"id"`
	Revision int64               `json:"revision"`
	Cells    []records.ExactCell `json:"cells"`
}

// ReadExactNumbers reads one path for an explicit, bounded set of opaque IDs in
// the caller's pinned transaction. It returns every live selected record, even
// if its field is absent. Missing/deleted IDs are absent from the result, never
// silently interpreted as records with no matching values. Pending authority
// writes are NOT overlaid; this is the transaction's published lake snapshot.
//
// Any unsupported numeric value in the selected scope fails the whole operation.
// Never discard unsupported cells and present the remaining count as exact.
// No schema changes, persistent all-field index, or user-authored SQL are needed.
// Direct transaction access is reference-test-only; normal readers use the
// supervised query protocol's exact numeric operations.
func ReadExactNumbers(ctx context.Context, tx *sql.Tx, tenant string, ids []string, path []records.Segment, limits ExactNumberLimits) ([]ExactNumberRecord, error) {
	if !referenceReadersEnabled {
		return nil, ErrUnguardedReader
	}
	if !validID(tenant) || len(ids) == 0 || limits.MaxRecords <= 0 || limits.MaxRecords > 1000 ||
		len(ids) > limits.MaxRecords || limits.MaxBytes < 2 || limits.MaxBytes > 8<<20 ||
		limits.MaxCells <= 0 || limits.MaxCells > records.MaxNodes {
		return nil, ErrInvalid
	}
	if len(path) > records.MaxDepth {
		return nil, ErrInvalid
	}
	for _, segment := range path {
		if (segment.Array && segment.Key != "") || len(segment.Key) > 2048 {
			return nil, ErrInvalid
		}
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !validID(id) || seen[id] {
			return nil, ErrInvalid
		}
		seen[id] = true
	}
	encoded, _ := json.Marshal(ids)
	const selection = ` FROM lake.current_records WHERE tenant=$1 AND NOT deleted
AND id IN (SELECT json_extract_string(value,'$') FROM json_each($2::JSON))`
	// The preflight and payload read share the same transaction snapshot. Do not
	// use LIMIT followed by a plausible-looking partial answer.
	var count, size int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(octet_length(encode(data))),0)`+selection, tenant, string(encoded)).Scan(&count, &size); err != nil {
		return nil, err
	}
	if count > int64(limits.MaxRecords) || size > int64(limits.MaxBytes) {
		return nil, records.ErrExactProjectionLimit
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,revision,data`+selection+` ORDER BY id`, tenant, string(encoded))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []ExactNumberRecord{}
	cellsLeft, bytesLeft := limits.MaxCells, limits.MaxBytes-2
	returned := map[string]bool{}
	var rawBytes int64
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var r ExactNumberRecord
		var raw string
		if err := rows.Scan(&r.ID, &r.Revision, &raw); err != nil {
			return nil, err
		}
		if returned[r.ID] || !seen[r.ID] || r.Revision <= 0 {
			return nil, ErrInvariant
		}
		returned[r.ID] = true
		rawBytes += int64(len(raw))
		if rawBytes > int64(limits.MaxBytes) || len(result) >= limits.MaxRecords {
			return nil, records.ErrExactProjectionLimit
		}
		r.Cells, err = records.ProjectExactNumbers([]byte(raw), path, cellsLeft, limits.MaxBytes)
		if err != nil {
			return nil, err
		}
		for _, cell := range r.Cells {
			if cell.State == "unsupported" {
				return nil, records.ErrExactNumericRange
			}
		}
		cellsLeft -= len(r.Cells)
		body, _ := json.Marshal(r)
		bytesLeft -= len(body)
		if len(result) > 0 {
			bytesLeft--
		}
		if bytesLeft < 0 {
			return nil, records.ErrExactProjectionLimit
		}
		result = append(result, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if int64(len(result)) != count || rawBytes != size {
		return nil, ErrInvariant
	}
	return result, nil
}
