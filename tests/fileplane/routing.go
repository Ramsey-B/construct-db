package fileplane

// Physical addressing for the qualification writer. See split.go for atomic
// online publication of directory changes and both table snapshots.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"jsonstorage/internal/execution/trino"
)

// Keep physical addressing out of caller-owned tenant/record identity. The
// legacy internal maintenance plan's Tenant slot is its selected partition value.
type SliceMaintenancePlan struct {
	Namespace, Operation, Slice string
	Base                        map[string]string
}

func (m SliceMaintenancePlan) maintenance() MaintenancePlan {
	return MaintenancePlan{m.Namespace, m.Operation, m.Slice, m.Base}
}

func (p *Plane) StageSliceRebuild(ctx context.Context, q *trino.Client, m SliceMaintenancePlan, epoch int64) error {
	collection, err := p.sliceCollectionLayout(ctx, m)
	if err != nil {
		return err
	}
	if collection {
		digest, err := m.maintenance().digest()
		if err != nil {
			return err
		}
		return p.stagePartitionTransform(ctx, q, m.maintenance(), epoch, digest, nil, nil, true)
	}
	return p.StagePartitionRebuild(ctx, q, m.maintenance(), epoch)
}

func (p *Plane) sliceCollectionLayout(ctx context.Context, m SliceMaintenancePlan) (bool, error) {
	collection := false
	for _, stage := range []string{"raw", "items"} {
		meta, _, err := p.maintenanceMetadata(ctx, m.Base[stage])
		if err != nil {
			return false, err
		}
		isCollection := isCollectionSchema(meta.CurrentSchema(), stage)
		if !meta.CurrentSchema().Equals(sliceSchema(stage)) && !isCollection {
			return false, errors.New("slice maintenance schema")
		}
		if stage == "raw" {
			collection = isCollection
		} else if collection != isCollection {
			return false, errors.New("mixed slice maintenance layout")
		}
	}
	return collection, nil
}

func (p *Plane) AdoptSliceRebuild(ctx context.Context, m SliceMaintenancePlan, epoch int64) error {
	collection, err := p.sliceCollectionLayout(ctx, m)
	if err != nil {
		return err
	}
	if collection {
		digest, err := m.maintenance().digest()
		if err != nil {
			return err
		}
		return p.adoptPartitionTransform(ctx, m.maintenance(), epoch, digest, nil, nil, nil, true)
	}
	return p.AdoptPartitionRebuild(ctx, m.maintenance(), epoch)
}

func routeHash(id string) string {
	h := sha256.Sum256([]byte(id))
	return hex.EncodeToString(h[:])
}

func routeSlice(tenant, prefix string) string {
	b, _ := json.Marshal([]string{tenant, prefix})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func routePrefixes(id string) []string {
	return hashPrefixes(routeHash(id))
}

func hashPrefixes(h string) []string {
	out := make([]string, len(h)+1)
	for i := range out {
		out[i] = h[:i]
	}
	return out
}

func sliceSchema(stage string) *iceberg.Schema {
	fields := schema(stage).Fields()
	fields = append(fields, iceberg.NestedField{ID: len(fields) + 1, Name: "slice", Type: iceberg.PrimitiveTypes.String, Required: true})
	return iceberg.NewSchema(0, fields...)
}

// Bootstrap only: no existing records or active publishers. Initial depth 0 or
// 1 provides small fixtures, not a fixed bucket-count architecture. The directory
// supports variable-depth prefixes; online child publication is a separate gate.
func (p *Plane) CreateRouted(ctx context.Context, ns string, tenants []string, depth int) (map[string]string, error) {
	return p.createRoutedSchema(ctx, ns, tenants, depth, sliceSchema)
}

func (p *Plane) createRoutedSchema(ctx context.Context, ns string, tenants []string, depth int, layout func(string) *iceberg.Schema) (map[string]string, error) {
	if !namespacePattern.MatchString(ns) || len(tenants) == 0 || len(tenants) > 16 || depth < 0 || depth > 1 {
		return nil, errors.New("routed bootstrap budget")
	}
	seen := map[string]bool{}
	for _, tenant := range tenants {
		if tenant == "" || len(tenant) > 4096 || !utf8.ValidString(tenant) || seen[tenant] {
			return nil, errors.New("routed tenant identity")
		}
		seen[tenant] = true
	}
	if err := p.Catalog.CreateNamespace(ctx, []string{ns}, nil); err != nil {
		return nil, err
	}
	bases := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		field, _ := layout(stage).FindFieldByName("slice")
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{field.ID}, FieldID: 1000, Name: "physical_slice", Transform: iceberg.IdentityTransform{}})
		tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, layout(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "commit.manifest-merge.enabled": "false", "write.metadata.previous-versions-max": "4", "write.metadata.delete-after-commit.enabled": "false", "write.parquet.compression-codec": "zstd"}))
		if err != nil {
			return nil, err
		}
		bases[stage] = tbl.MetadataLocation()
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_domains(namespace,epoch,raw_location,items_location) VALUES($1,1,$2,$3)`, ns, bases["raw"], bases["items"]); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_routing_domains VALUES($1,1)`, ns); err != nil {
		return nil, err
	}
	prefixes := []string{""}
	if depth == 1 {
		prefixes = make([]string, 16)
		for i := range prefixes {
			prefixes[i] = fmt.Sprintf("%x", i)
		}
	}
	for _, tenant := range tenants {
		for _, prefix := range prefixes {
			if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_routes(namespace,tenant,prefix,slice,born) VALUES($1,$2,$3,$4,1)`, ns, tenant, prefix, routeSlice(tenant, prefix)); err != nil {
				return nil, err
			}
		}
	}
	return bases, tx.Commit()
}

// Called while the ordinary domain row is locked. A prepared operation cannot
// be rebound to a different routing version, even when its logical input matches.
func bindRouteIntent(ctx context.Context, tx *sql.Tx, plan Plan) error {
	var version int64
	err := tx.QueryRowContext(ctx, `SELECT version FROM qualification.file_routing_domains WHERE namespace=$1`, plan.Namespace).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_route_intents VALUES($1,$2,$3) ON CONFLICT(namespace,operation) DO UPDATE SET version=excluded.version WHERE file_route_intents.version=excluded.version`, plan.Namespace, plan.Operation, version)
	return maintenanceOneRow(res, err)
}

func (p *Plane) routeRows(ctx context.Context, plan Plan, keys []key, raw, items []map[string]any) ([]map[string]any, error) {
	lookups := make([]routeLookup, len(keys))
	for i, k := range keys {
		lookups[i] = routeLookup{k.Tenant, routeHash(k.ID)}
	}
	slices, err := p.resolveWriteRoutes(ctx, plan, lookups)
	if err != nil {
		return nil, err
	}
	routes := map[key]string{}
	keyRows := make([]map[string]any, 0, len(keys))
	for i, k := range keys {
		routes[k] = slices[i]
		keyRows = append(keyRows, map[string]any{"tenant": k.Tenant, "id": k.ID, "slice": slices[i]})
	}
	for _, rows := range [][]map[string]any{raw, items} {
		for _, row := range rows {
			row["slice"] = routes[key{row["tenant"].(string), row["id"].(string)}]
		}
	}
	return keyRows, nil
}

type routeLookup struct{ Tenant, Hash string }

func (p *Plane) resolveWriteRoutes(ctx context.Context, plan Plan, keys []routeLookup) ([]string, error) {
	var version int64
	// Published base plus route version is coherent under the existing domain
	// publication lock. The actual catalog trigger rechecks version at commit.
	err := p.DB.QueryRowContext(ctx, `SELECT i.version FROM qualification.file_route_intents i JOIN qualification.file_routing_domains r USING(namespace) JOIN qualification.file_domains d USING(namespace) WHERE i.namespace=$1 AND i.operation=$2 AND i.version=r.version AND d.raw_location=$3 AND d.items_location=$4`, plan.Namespace, plan.Operation, plan.Base["raw"], plan.Base["items"]).Scan(&version)
	if err != nil {
		return nil, err
	}
	routes := make([]string, len(keys))
	for start := 0; start < len(keys); start += 64 {
		batch := keys[start:min(start+64, len(keys))]
		var indices []int64
		var tenants, prefixes []string
		for i, k := range batch {
			for _, prefix := range hashPrefixes(k.Hash) {
				indices = append(indices, int64(i))
				tenants = append(tenants, k.Tenant)
				prefixes = append(prefixes, prefix)
			}
		}
		// Exactly 65 primary-key candidates per key, in batches of at most 64.
		// Never load the entire tenant directory or inspect old data files.
		rows, err := p.DB.QueryContext(ctx, `SELECT c.i,r.slice FROM unnest($3::bigint[],$4::text[],$5::text[]) c(i,tenant,prefix) JOIN LATERAL (SELECT slice FROM qualification.file_routes WHERE namespace=$1 AND tenant=c.tenant AND prefix=c.prefix AND born<=$2 AND (retired IS NULL OR retired>$2) LIMIT 1) r ON true`, plan.Namespace, version, indices, tenants, prefixes)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var i int
			var slice string
			if err = rows.Scan(&i, &slice); err != nil {
				break
			}
			if i < 0 || i >= len(batch) || routes[start+i] != "" || slice == "" {
				err = errors.New("ambiguous or invalid physical route")
				break
			}
			routes[start+i] = slice
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	for _, slice := range routes {
		if slice == "" {
			return nil, errors.New("missing physical route")
		}
	}
	return routes, nil
}
