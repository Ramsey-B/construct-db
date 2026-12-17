package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/queryspec"
)

// Convert one already validated compact record into the unchanged v2 STRUCT /
// LIST contract. Do not build a vector-wide JSON-expression tree: its nested
// extraction state can exceed the engine budget on small source units. No record
// or decoded tree is retained by this immutable, engine-local converter.
type typedProjectionConverter struct {
	projection    scalarProjection
	node          *queryspec.TypedProjectionNode
	result        duckdb.TypeInfo
	allowMismatch bool // scalar backfill must retain state 3 for exact fallback
}

func typedProjectionFunction(p scalarProjection) string {
	wire, _ := json.Marshal(p)
	return "lake_typed_" + hashString(string(wire))
}

func typedProjectionType(p scalarProjection, node *queryspec.TypedProjectionNode) (duckdb.TypeInfo, error) {
	bigint, _ := duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	integer, _ := duckdb.NewTypeInfo(duckdb.TYPE_INTEGER)
	ordinal, _ := duckdb.NewStructEntry(bigint, "ordinal")
	entries := []duckdb.StructEntry{ordinal}
	for _, i := range node.Fields {
		kind, ok := map[string]duckdb.Type{"string": duckdb.TYPE_VARCHAR, "integer": duckdb.TYPE_BIGINT, "boolean": duckdb.TYPE_BOOLEAN}[p.Fields[i].Type]
		if !ok {
			return nil, ErrEvidence
		}
		info, _ := duckdb.NewTypeInfo(kind)
		value, _ := duckdb.NewStructEntry(info, fmt.Sprintf("f%d_v", i))
		state, _ := duckdb.NewStructEntry(integer, fmt.Sprintf("f%d_s", i))
		entries = append(entries, value, state)
	}
	for _, child := range node.Children {
		info, err := typedProjectionType(p, child)
		if err != nil {
			return nil, err
		}
		list, err := duckdb.NewListInfo(info)
		if err != nil {
			return nil, err
		}
		state, _ := duckdb.NewStructEntry(integer, "s")
		items, _ := duckdb.NewStructEntry(list, "items")
		container, err := duckdb.NewStructInfo(state, items)
		if err != nil {
			return nil, err
		}
		entry, _ := duckdb.NewStructEntry(container, child.Alias)
		entries = append(entries, entry)
	}
	return duckdb.NewStructInfo(entries[0], entries[1:]...)
}

func typedProjectionPath(doc any, path []string) (any, int32) {
	for _, key := range path {
		obj, ok := doc.(map[string]any)
		if !ok {
			return nil, 1
		}
		doc, ok = obj[key]
		if !ok {
			return nil, 1
		}
	}
	if doc == nil {
		return nil, 2
	}
	return doc, 4
}

func (c *typedProjectionConverter) convert(ctx context.Context, node *queryspec.TypedProjectionNode, doc any, ordinal int64) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := map[string]any{"ordinal": ordinal}
	for _, i := range node.Fields {
		field := c.projection.Fields[i]
		value, state := typedProjectionPath(doc, field.Path)
		if state == 4 {
			valid := false
			switch field.Type {
			case "string":
				_, valid = value.(string)
			case "boolean":
				_, valid = value.(bool)
			case "integer":
				if number, ok := value.(json.Number); ok {
					parsed, err := strconv.ParseInt(string(number), 10, 64)
					value, valid = parsed, err == nil
				}
			}
			if !valid {
				if !c.allowMismatch {
					return nil, ErrEvidence
				}
				value, state = nil, 3
			}
		}
		out[fmt.Sprintf("f%d_v", i)], out[fmt.Sprintf("f%d_s", i)] = value, state
	}
	for _, child := range node.Children {
		value, state := typedProjectionPath(doc, child.Path)
		var items any
		if state == 4 {
			array, ok := value.([]any)
			if !ok {
				return nil, ErrEvidence
			}
			values := make([]any, len(array)) // bounded by one compact record
			for i, member := range array {
				converted, err := c.convert(ctx, child, member, int64(i))
				if err != nil {
					return nil, err
				}
				values[i] = converted
			}
			items = values
		}
		out[child.Alias] = map[string]any{"s": state, "items": items}
	}
	return out, nil
}

func (c *typedProjectionConverter) Config() duckdb.ScalarFuncConfig {
	text, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{text}, ResultTypeInfo: c.result}
}

func (c *typedProjectionConverter) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowContextExecutor: func(ctx context.Context, args []driver.Value) (any, error) {
		raw, ok := args[0].(string)
		if !ok || len(raw) > maxSubtreeBytes {
			return nil, ErrEvidence
		}
		d := json.NewDecoder(strings.NewReader(raw))
		d.UseNumber()
		var doc, trailing any
		if d.Decode(&doc) != nil || d.Decode(&trailing) != io.EOF {
			return nil, ErrEvidence
		}
		return c.convert(ctx, c.node, doc, 0)
	}}
}

func ensureTypedProjectionConverter(ctx context.Context, db *sql.DB, p scalarProjection) error {
	return ensureProjectionConverter(ctx, db, p, typedProjectionFunction(p), false)
}

func scalarBackfillProjection(fields []QueryField) scalarProjection {
	return scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: fields}
}

func scalarBackfillFunction(fields []QueryField) string {
	return "scalar_" + typedProjectionFunction(scalarBackfillProjection(fields))
}

func ensureProjectionConverter(ctx context.Context, db *sql.DB, p scalarProjection, name string, allowMismatch bool) error {
	var exists bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM duckdb_functions() WHERE function_name=?)", name).Scan(&exists); err != nil || exists {
		return err
	}
	var node *queryspec.TypedProjectionNode
	var err error
	if allowMismatch {
		// Internal scalar staging is not a typed-array artifact layout. Keep the
		// public layout validator's requirement for an actual array unchanged.
		node = &queryspec.TypedProjectionNode{}
		for i, field := range p.Fields {
			if field.Array != nil || len(field.Nested) != 0 || queryspec.ValidatePath(field.Path) != nil {
				return ErrEvidence
			}
			node.Fields = append(node.Fields, i)
		}
	} else {
		node, err = queryspec.TypedProjectionTree(p)
		if err != nil {
			return err
		}
	}
	result, err := typedProjectionType(p, node)
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return duckdb.RegisterScalarUDF(conn, name, &typedProjectionConverter{projection: p, node: node, result: result, allowMismatch: allowMismatch})
}
