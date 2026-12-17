package fileplane

// Opt-in, immutable selected-field projection. Eight shared varchar slots avoid
// one table/column per collection or a global index of every scalar occurrence.
// This first layout handles root strings and one array group, not all JSON types.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"jsonstorage/internal/jsonprofile"
)

type StringProjection struct {
	Scope jsonprofile.Collection `json:"scope"`
	Paths []string               `json:"paths"`
	Array string                 `json:"array,omitempty"`
}

const stringProjectionSQL = `CREATE TABLE IF NOT EXISTS qualification.file_string_projections (
 namespace TEXT NOT NULL REFERENCES qualification.file_collection_domains,
 tenant TEXT NOT NULL, collection TEXT NOT NULL, definition BYTEA NOT NULL,
 PRIMARY KEY(namespace,tenant,collection)
);`

func projectedCollectionSchema(stage string) *iceberg.Schema {
	if stage == "raw" {
		return collectionSchema(stage)
	}
	f := append([]iceberg.NestedField{}, collectionSchema(stage).Fields()...)
	f = append(f, iceberg.NestedField{ID: 7, Name: "projection", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 8, Name: "ordinal", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 9, Name: "complete", Type: iceberg.PrimitiveTypes.Bool, Required: true})
	for i := 0; i < 8; i++ {
		f = append(f, iceberg.NestedField{ID: 10 + i, Name: fmt.Sprintf("s%d", i), Type: iceberg.PrimitiveTypes.String})
	}
	return iceberg.NewSchema(0, f...)
}

func isCollectionSchema(s *iceberg.Schema, stage string) bool {
	return s.Equals(collectionSchema(stage)) || s.Equals(projectedCollectionSchema(stage))
}

// Decode the structural catalog path, not an executable SQL/JSONPath expression.
func projectionKeys(path string) ([]string, error) {
	if _, err := relationPath(path); err != nil {
		return nil, err
	}
	var keys []string
	left := path[1:]
	for left != "" {
		d := json.NewDecoder(strings.NewReader(left[1:]))
		var key string
		if d.Decode(&key) != nil {
			return nil, ErrRelational
		}
		keys = append(keys, key)
		left = left[int(d.InputOffset())+2:]
	}
	return keys, nil
}

func (d StringProjection) validate() error {
	if d.Scope.Validate() != nil || len(d.Paths) == 0 || len(d.Paths) > 8 {
		return ErrRelational
	}
	if d.Array != "" {
		if _, e := projectionKeys(d.Array); e != nil {
			return e
		}
	}
	seen := map[string]bool{}
	hasArray := false
	for _, path := range d.Paths {
		if seen[path] {
			return ErrRelational
		}
		seen[path] = true
		p := path
		if d.Array != "" && strings.HasPrefix(p, d.Array+"[]") {
			p = "$" + strings.TrimPrefix(p, d.Array+"[]")
			hasArray = true
		}
		if _, e := projectionKeys(p); e != nil {
			return e
		}
	}
	if d.Array != "" && !hasArray {
		return ErrRelational
	}
	return nil
}

func (d StringProjection) fingerprint() string {
	b, _ := json.Marshal(d)
	return catalogHash("selected-string-projection-v1", string(b))
}

// Definition enrollment is fresh-domain-only: no in-place changes or inference
// that old snapshots were projected. Later automatic rollout needs a backfill fence.
func (p *Plane) CreateProjectedCollectionDomain(ctx context.Context, ns string, tenants []string, depth int, definitions []StringProjection) (map[string]string, error) {
	if len(definitions) == 0 || len(definitions) > 32 {
		return nil, ErrRelational
	}
	seen := map[jsonprofile.Collection]bool{}
	for _, d := range definitions {
		if d.validate() != nil || seen[d.Scope] {
			return nil, ErrRelational
		}
		seen[d.Scope] = true
		found := false
		for _, t := range tenants {
			found = found || t == d.Scope.TenantID
		}
		if !found {
			return nil, ErrRelational
		}
	}
	bases, err := p.createCollectionDomain(ctx, ns, tenants, depth, true)
	if err != nil {
		return nil, err
	}
	if _, err = p.DB.ExecContext(ctx, stringProjectionSQL); err != nil {
		return nil, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var fresh bool
	err = tx.QueryRowContext(ctx, `SELECT d.active_op IS NULL AND a.generation=1 FROM qualification.file_domains d JOIN qualification.file_collection_authority a USING(namespace) WHERE namespace=$1 FOR UPDATE OF d`, ns).Scan(&fresh)
	if err != nil {
		return nil, err
	}
	if !fresh {
		return nil, ErrCollectionAdmission
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_projection_coverage_domains(namespace) VALUES($1)`, ns); err != nil {
		return nil, err
	}
	for _, d := range definitions {
		b, _ := json.Marshal(d)
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_string_projections VALUES($1,$2,$3,$4)`, ns, d.Scope.TenantID, d.Scope.CollectionID, b); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_projection_coverage(namespace,tenant,collection,fingerprint) VALUES($1,$2,$3,$4)`, ns, d.Scope.TenantID, d.Scope.CollectionID, d.fingerprint()); err != nil {
			return nil, err
		}
	}
	return bases, tx.Commit()
}

func (p *Plane) readStringProjection(ctx context.Context, ns string, scope jsonprofile.Collection) (StringProjection, error) {
	d := StringProjection{Scope: scope}
	var b []byte
	err := p.DB.QueryRowContext(ctx, `SELECT definition FROM qualification.file_string_projections WHERE namespace=$1 AND tenant=$2 AND collection=$3`, ns, scope.TenantID, scope.CollectionID).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return d, nil
	}
	if err != nil {
		return d, err
	}
	if len(b) > 32768 || json.Unmarshal(b, &d) != nil || d.Scope != scope || d.validate() != nil {
		return d, ErrRelational
	}
	return d, nil
}

func projectionValue(v any, keys []string) (any, bool) {
	for _, key := range keys {
		if v == nil {
			return nil, true
		}
		obj, ok := v.(map[string]any)
		if !ok {
			return nil, false
		}
		v = obj[key]
	}
	return v, true
}

// Always emit a root coverage row, even when no selected value exists. Any
// ambiguity/type drift/fanout budget failure emits ONLY complete=false; raw
// acceptance remains independent. There is no silently truncated projection.
func (d StringProjection) rows(m CollectionMutation, slice string, byteBudget int) []map[string]any {
	fingerprint, routeKey := d.fingerprint(), collectionRouteHash(m.Collection, m.ID)
	base := func(ordinal int) map[string]any {
		return map[string]any{
			"tenant": m.Tenant, "collection": m.Collection, "id": m.ID, "revision": m.Revision,
			"route_key": routeKey, "slice": slice,
			"projection": fingerprint, "ordinal": ordinal, "complete": true,
		}
	}
	root := base(-1)
	refuse := func() []map[string]any { r := base(-1); r["complete"] = false; return []map[string]any{r} }
	if d.validate() != nil || len(m.Body) > 128<<10 || byteBudget <= 0 {
		return refuse()
	}
	// Reuse the bounded ambiguity/Unicode validator without introducing the
	// legacy records package's DuckDB dependency into the distributed writer.
	limits := jsonprofile.DefaultLimits()
	limits.RecordBytes = 128 << 10
	limits.ScalarBytes = 4096
	limits.SketchEntries = 16
	validator, err := jsonprofile.New(jsonprofile.Source{Collection: d.Scope, Slice: "projection", Snapshot: "validation"}, limits)
	if err != nil || validator.Observe([]byte(m.Body)) != nil {
		return refuse()
	}
	decoder := json.NewDecoder(strings.NewReader(m.Body))
	decoder.UseNumber()
	var doc any
	if decoder.Decode(&doc) != nil {
		return refuse()
	}
	var elements []any
	if d.Array != "" {
		keys, _ := projectionKeys(d.Array)
		v, ok := projectionValue(doc, keys)
		if !ok {
			return refuse()
		}
		if v != nil {
			elements, ok = v.([]any)
			if !ok || len(elements) > 64 {
				return refuse()
			}
		}
	}
	rows := []map[string]any{root}
	for i := range elements {
		rows = append(rows, base(i))
	}
	for i, path := range d.Paths {
		column := fmt.Sprintf("s%d", i)
		array := d.Array != "" && strings.HasPrefix(path, d.Array+"[]")
		if array {
			path = "$" + strings.TrimPrefix(path, d.Array+"[]")
		}
		keys, _ := projectionKeys(path)
		set := func(row map[string]any, object any) bool {
			v, ok := projectionValue(object, keys)
			if !ok {
				return false
			}
			if v == nil {
				return true
			}
			s, ok := v.(string)
			if !ok || len(s) > 4096 {
				return false
			}
			row[column] = s
			return true
		}
		if array {
			for j, v := range elements {
				if !set(rows[j+1], v) {
					return refuse()
				}
			}
		} else {
			if !set(root, doc) {
				return refuse()
			}
			for _, row := range rows[1:] {
				if v, ok := root[column]; ok {
					row[column] = v
				}
			}
		}
	}
	b, _ := json.Marshal(rows)
	if len(b) > byteBudget {
		return refuse()
	}
	return rows
}
