package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/queryspec"
)

var projectionCalendarFormats = [...]string{"iso-date", "rfc3339-date-time"}

// A compact record has at most 32 fields. Carry two failure bits per field
// through the aggregate, so every array member can be checked in one traversal
// of the already shape-validated JSON.
type projectionCalendarValidator struct {
	layout scalarProjection
	tree   *queryspec.TypedProjectionNode
}

func (*projectionCalendarValidator) Config() duckdb.ScalarFuncConfig {
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	mask, _ := duckdb.NewTypeInfo(duckdb.TYPE_UBIGINT)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{text}, ResultTypeInfo: mask}
}

func (v *projectionCalendarValidator) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, args []driver.Value) (any, error) {
		doc := args[0].(string)
		if len(doc) > maxSubtreeBytes {
			return nil, ErrEvidence
		}
		d := json.NewDecoder(strings.NewReader(doc))
		d.UseNumber()
		var raw any
		if err := d.Decode(&raw); err != nil {
			return nil, err
		}
		var invalid uint64
		err := v.check(ctx, v.tree, raw, &invalid)
		return invalid, err
	}}
}

func (v *projectionCalendarValidator) check(ctx context.Context, node *queryspec.TypedProjectionNode, raw any, invalid *uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, at := range node.Fields {
		field := v.layout.Fields[at]
		if field.Type != "string" {
			continue
		}
		value, state := typedProjectionPath(raw, field.Path)
		if state != 4 {
			continue
		}
		text, ok := value.(string)
		if !ok {
			return ErrEvidence
		}
		for i, format := range projectionCalendarFormats {
			bit := uint64(1) << uint(2*at+i)
			if *invalid&bit == 0 && !queryspec.MatchesCalendarFormat(text, format) {
				*invalid |= bit
			}
		}
	}
	for _, child := range node.Children {
		value, state := typedProjectionPath(raw, child.Path)
		if state != 4 {
			continue
		}
		members, ok := value.([]any)
		if !ok {
			return ErrEvidence
		}
		for _, member := range members {
			if err := v.check(ctx, child, member, invalid); err != nil {
				return err
			}
		}
	}
	return nil
}

func ensureProjectionCalendarValidator(ctx context.Context, db *sql.DB, p scalarProjection) (string, error) {
	wire, _ := json.Marshal(p)
	name := "lake_projection_calendars_" + hashString(string(wire))
	var exists bool
	err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM duckdb_functions() WHERE function_name=?)", name).Scan(&exists)
	if err != nil || exists {
		return name, err
	}
	tree, err := queryspec.TypedProjectionTree(p)
	if err != nil {
		return "", err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	return name, duckdb.RegisterScalarUDF(conn, name, &projectionCalendarValidator{layout: p, tree: tree})
}
