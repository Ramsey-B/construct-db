package fileplane

// Qualification-only online split: private bounded data movement followed by
// one fenced PostgreSQL publication of both snapshots and the route directory.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/apache/iceberg-go"

	"jsonstorage/internal/execution/trino"
)

type SplitPlan struct {
	Namespace, Operation, Tenant, Prefix string
	Version                              int64
	Base                                 map[string]string
}

func (s SplitPlan) maintenance() MaintenancePlan {
	return MaintenancePlan{s.Namespace, s.Operation, routeSlice(s.Tenant, s.Prefix), s.Base}
}

func (s SplitPlan) digest() (string, error) {
	if _, err := s.maintenance().digest(); err != nil {
		return "", err
	}
	if s.Version <= 0 || s.Version == math.MaxInt64 || len(s.Prefix) >= 64 || strings.Trim(s.Prefix, "0123456789abcdef") != "" || s.Tenant == "" || len(s.Tenant) > 4096 || !utf8.ValidString(s.Tenant) || strings.ContainsRune(s.Tenant, 0) {
		return "", errors.New("split route binding")
	}
	b, _ := json.Marshal(struct {
		Protocol string
		Plan     SplitPlan
	}{"physical-split-v1", s})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

const splitSQL = `CREATE TABLE IF NOT EXISTS qualification.file_split_publications (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, digest TEXT NOT NULL,
 route_version BIGINT NOT NULL CHECK(route_version>1),
 PRIMARY KEY(namespace,operation),
 FOREIGN KEY(namespace,operation) REFERENCES qualification.file_maintenance_publications
);`

func (s SplitPlan) checkRoute(ctx context.Context, tx *sql.Tx) error {
	var version int64
	var slice string
	err := tx.QueryRowContext(ctx, `SELECT d.version,r.slice FROM qualification.file_routing_domains d JOIN qualification.file_routes r USING(namespace) WHERE d.namespace=$1 AND r.tenant=$2 AND r.prefix=$3 AND r.born<=d.version AND r.retired IS NULL`, s.Namespace, s.Tenant, s.Prefix).Scan(&version, &slice)
	if err != nil {
		return err
	}
	if version != s.Version || slice != routeSlice(s.Tenant, s.Prefix) {
		return errors.New("split stale route")
	}
	return nil
}

func sqlString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func (s SplitPlan) projection(stage string) string {
	return s.projectionSchema(sliceSchema(stage), "lower(to_hex(sha256(to_utf8(id))))")
}

func (s SplitPlan) projectionSchema(layout *iceberg.Schema, hash string) string {
	address := fmt.Sprintf("CASE substr(%s,%d,1)", hash, len(s.Prefix)+1)
	for _, digit := range "0123456789abcdef" {
		address += " WHEN '" + string(digit) + "' THEN '" + routeSlice(s.Tenant, s.Prefix+string(digit)) + "'"
	}
	// INSERT without a target column list is positional. New layouts can append
	// projection columns after slice; replace slice in place, never move it last.
	var columns []string
	for _, field := range layout.Fields() {
		if field.Name == "slice" {
			columns = append(columns, address+" END")
		} else {
			columns = append(columns, `"`+field.Name+`"`)
		}
	}
	return strings.Join(columns, ",")
}

func (p *Plane) StageSplit(ctx context.Context, q *trino.Client, s SplitPlan, epoch int64) error {
	digest, err := s.digest()
	if err != nil {
		return err
	}
	if epoch <= 0 {
		return errors.New("split epoch")
	}
	if _, err = p.DB.ExecContext(ctx, splitSQL); err != nil {
		return err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	var owner int64
	var raw, items string
	err = tx.QueryRowContext(ctx, `SELECT epoch,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 AND active_op IS NULL FOR UPDATE`, s.Namespace).Scan(&owner, &raw, &items)
	if err == nil && (owner != epoch || raw != s.Base["raw"] || items != s.Base["items"]) {
		err = errors.New("split publication base")
	}
	if err == nil {
		err = s.checkRoute(ctx, tx)
	}
	tx.Rollback()
	if err != nil {
		return err
	}
	projections, err := p.splitProjections(ctx, q, s)
	if err != nil {
		return err
	}
	return p.stagePartitionTransform(ctx, q, s.maintenance(), epoch, digest, func(stage string) string { return projections[stage] }, nil, true)
}

// Read-only preflight is safe to repeat after a crash. All mutating split
// statements in the autonomous path use the durable query-outcome journal.
func (p *Plane) splitProjections(ctx context.Context, q *trino.Client, s SplitPlan) (map[string]string, error) {
	projections := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		meta, _, err := p.maintenanceMetadata(ctx, s.Base[stage])
		if err != nil {
			return nil, err
		}
		collection := isCollectionSchema(meta.CurrentSchema(), stage)
		if !meta.CurrentSchema().Equals(sliceSchema(stage)) && !collection {
			return nil, errors.New("split schema")
		}
		inv, err := p.PartitionInventory(ctx, s.maintenance(), stage)
		if err != nil {
			return nil, err
		}
		hash := "lower(to_hex(sha256(to_utf8(id))))"
		extra := ""
		if collection {
			hash = "route_key"
			extra = " OR route_key<>" + collectionRouteSQL
		}
		projections[stage] = s.projectionSchema(meta.CurrentSchema(), hash)
		if inv.Data == 0 {
			continue
		}
		statement := fmt.Sprintf("SELECT count(*) FROM lake.%s.%s FOR VERSION AS OF %d WHERE slice=%s AND (tenant<>%s OR substr(%s,1,%d)<>%s%s)", s.Namespace, stage, meta.CurrentSnapshot().SnapshotID, sqlString(routeSlice(s.Tenant, s.Prefix)), sqlString(s.Tenant), hash, len(s.Prefix), sqlString(s.Prefix), extra)
		result, err := q.Query(ctx, statement)
		if err != nil {
			return nil, err
		}
		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || string(result.Rows[0][0]) != "0" {
			return nil, errors.New("split parent contains misrouted rows")
		}
	}
	return projections, nil
}

func (p *Plane) AdoptSplit(ctx context.Context, s SplitPlan, epoch int64) error {
	return p.adoptSplit(ctx, s, epoch, nil, nil)
}

// Fault hooks run inside the transaction; no engine/object IO runs under locks.
func (p *Plane) adoptSplit(ctx context.Context, s SplitPlan, epoch int64, afterRaw, afterRoutes func() error) error {
	digest, err := s.digest()
	if err != nil {
		return err
	}
	return p.adoptPartitionTransform(ctx, s.maintenance(), epoch, digest, func(tx *sql.Tx) error {
		return s.checkRoute(ctx, tx)
	}, func(tx *sql.Tx) error {
		return publishSplitRoutes(ctx, tx, s, digest, afterRoutes)
	}, afterRaw, true)
}

func publishSplitRoutes(ctx context.Context, tx *sql.Tx, s SplitPlan, digest string, afterRoutes func() error) error {
	r, err := tx.ExecContext(ctx, `UPDATE qualification.file_routes SET retired=$4 WHERE namespace=$1 AND tenant=$2 AND prefix=$3 AND retired IS NULL`, s.Namespace, s.Tenant, s.Prefix, s.Version+1)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	for _, digit := range "0123456789abcdef" {
		prefix := s.Prefix + string(digit)
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_routes(namespace,tenant,prefix,slice,born) VALUES($1,$2,$3,$4,$5)`, s.Namespace, s.Tenant, prefix, routeSlice(s.Tenant, prefix), s.Version+1); err != nil {
			return err
		}
	}
	r, err = tx.ExecContext(ctx, `UPDATE qualification.file_routing_domains SET version=$3 WHERE namespace=$1 AND version=$2`, s.Namespace, s.Version, s.Version+1)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_split_publications VALUES($1,$2,$3,$4)`, s.Namespace, s.Operation, digest, s.Version+1)
	if err != nil {
		return err
	}
	if afterRoutes != nil {
		if err = afterRoutes(); err != nil {
			return err
		}
	}
	return enqueueSplitProfiles(ctx, tx, s)
}

// Return this operation's immutable snapshot pair AND routing version, even if
// another split has since committed. Never substitute the current directory.
func (p *Plane) RecoverSplit(ctx context.Context, s SplitPlan) (RoutedPublication, error) {
	var out RoutedPublication
	digest, err := s.digest()
	if err != nil {
		return out, err
	}
	err = p.DB.QueryRowContext(ctx, `SELECT m.raw_location,m.items_location,m.raw_snapshot,m.items_snapshot,r.route_version FROM qualification.file_maintenance_publications m JOIN qualification.file_split_publications r USING(namespace,operation,digest) WHERE m.namespace=$1 AND m.operation=$2 AND m.digest=$3`, s.Namespace, s.Operation, digest).Scan(&out.RawLocation, &out.ItemsLocation, &out.RawSnapshot, &out.ItemsSnapshot, &out.RouteVersion)
	return out, err
}

// Selective readers resolve through their durable pin, not a caller-supplied
// arbitrary version. Keep the pin alive until every engine query has completed.
func (p *Plane) ResolvePinnedRoute(ctx context.Context, ns, reader, tenant, id string) (string, error) {
	rows, err := p.DB.QueryContext(ctx, `SELECT r.slice FROM qualification.file_reader_pins p JOIN qualification.file_routes r ON r.namespace=p.namespace AND r.born<=p.route_version AND (r.retired IS NULL OR r.retired>p.route_version) WHERE p.namespace=$1 AND p.reader=$2 AND r.tenant=$3 AND r.prefix=ANY($4::text[])`, ns, reader, tenant, routePrefixes(id))
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var slice string
	for rows.Next() {
		if slice != "" {
			return "", errors.New("ambiguous pinned route")
		}
		if err = rows.Scan(&slice); err != nil {
			return "", err
		}
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	if slice == "" {
		return "", errors.New("missing pin or route")
	}
	return slice, nil
}
