// Package fileplane is an isolated architectural experiment, not the API writer.
package fileplane

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud"
	"github.com/apache/iceberg-go/table"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

//go:embed guard.sql
var guardSQL string

type Mutation struct {
	Tenant   string `json:"tenant"`
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
	Body     string `json:"body"`
	Delete   bool   `json:"delete"`
}

type Plan struct {
	Namespace string            `json:"namespace"`
	Operation string            `json:"operation"`
	Base      map[string]string `json:"base"`
	Mutations []Mutation        `json:"mutations"`
}

type key struct {
	Tenant string `json:"tenant"`
	ID     string `json:"id"`
}

var namespacePattern = regexp.MustCompile(`^fp_[0-9]+$`)
var exactPrice = regexp.MustCompile(`^-?(0|[1-9][0-9]{0,27})(\.[0-9]{1,2})?$`)

// Small, deterministic fixture projection; raw JSON stays byte-for-byte intact.
// A generic inferred projection compiler is deliberately not part of this spike.
func (p Plan) rows() (keys []key, raw, items []map[string]any, err error) {
	if len(p.Mutations) == 0 || len(p.Mutations) > 4096 {
		return nil, nil, nil, errors.New("operation count budget")
	}
	latest := map[key]Mutation{}
	bytes := 0
	for _, m := range p.Mutations {
		bytes += len(m.Body) + len(m.Tenant) + len(m.ID)
		if bytes > 4<<20 || m.Revision <= 0 || !utf8.ValidString(m.Body) || !utf8.ValidString(m.ID) || !utf8.ValidString(m.Tenant) || len(m.ID) > 4096 || len(m.Tenant) > 4096 {
			return nil, nil, nil, errors.New("input budget or identity/revision")
		}
		if m.Delete {
			if m.Body != "" {
				return nil, nil, nil, errors.New("delete carries body")
			}
		} else if !json.Valid([]byte(m.Body)) {
			return nil, nil, nil, errors.New("invalid JSON")
		}
		k := key{m.Tenant, m.ID}
		if prev, ok := latest[k]; ok && m.Revision <= prev.Revision {
			return nil, nil, nil, errors.New("non-increasing in-batch revision")
		}
		latest[k] = m
	}
	for k := range latest {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Tenant == keys[j].Tenant {
			return keys[i].ID < keys[j].ID
		}
		return keys[i].Tenant < keys[j].Tenant
	})
	for _, k := range keys {
		m := latest[k]
		if m.Delete {
			continue
		}
		raw = append(raw, map[string]any{"tenant": m.Tenant, "id": m.ID, "revision": m.Revision, "body": m.Body})
		var doc struct {
			Account string `json:"account"`
			Owner   string `json:"owner"`
			Items   []struct {
				Label   *string     `json:"label"`
				Version *string     `json:"version"`
				Price   json.Number `json:"price"`
			} `json:"items"`
		}
		if err = json.Unmarshal([]byte(m.Body), &doc); err != nil {
			return
		}
		if len(items)+len(doc.Items) > 65536 {
			err = errors.New("array work budget")
			return
		}
		for i, item := range doc.Items {
			var price any
			if item.Price != "" {
				if !exactPrice.MatchString(item.Price.String()) {
					err = errors.New("price is not exact decimal(30,2)")
					return
				}
				price = item.Price.String()
			}
			items = append(items, map[string]any{"tenant": m.Tenant, "id": m.ID, "revision": m.Revision, "ordinal": i + 1, "label": nullableString(item.Label), "version": nullableString(item.Version), "price": price, "account": doc.Account, "owner": doc.Owner})
		}
	}
	return
}

func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func (p Plan) digest() (string, error) {
	if !namespacePattern.MatchString(p.Namespace) || p.Operation == "" || len(p.Operation) > 128 || p.Base["raw"] == "" || p.Base["items"] == "" {
		return "", errors.New("missing plan binding")
	}
	if _, _, _, err := p.rows(); err != nil {
		return "", err
	}
	b, err := json.Marshal(struct {
		Protocol string
		Plan     Plan
	}{"fileplane-v1", p})
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func schema(stage string) *iceberg.Schema {
	f := []iceberg.NestedField{{ID: 1, Name: "tenant", Type: iceberg.PrimitiveTypes.String, Required: true}, {ID: 2, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true}, {ID: 3, Name: "revision", Type: iceberg.PrimitiveTypes.Int64, Required: true}}
	if stage == "raw" {
		f = append(f, iceberg.NestedField{ID: 4, Name: "body", Type: iceberg.PrimitiveTypes.String, Required: true})
	} else {
		f = append(f, iceberg.NestedField{ID: 4, Name: "ordinal", Type: iceberg.PrimitiveTypes.Int64, Required: true}, iceberg.NestedField{ID: 5, Name: "label", Type: iceberg.PrimitiveTypes.String}, iceberg.NestedField{ID: 6, Name: "version", Type: iceberg.PrimitiveTypes.String}, iceberg.NestedField{ID: 7, Name: "price", Type: iceberg.DecimalTypeOf(30, 2)}, iceberg.NestedField{ID: 8, Name: "account", Type: iceberg.PrimitiveTypes.String}, iceberg.NestedField{ID: 9, Name: "owner", Type: iceberg.PrimitiveTypes.String})
	}
	return iceberg.NewSchema(0, f...)
}

type Plane struct {
	DB         *sql.DB
	DSN        string
	Props      iceberg.Properties
	Catalog    *sqlcat.Catalog
	commitHook func(table.CatalogIO) table.CatalogIO // fault injection, qualification only
}

func Open(ctx context.Context, dsn, s3 string) (*Plane, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	p := &Plane{DB: db, DSN: dsn, Props: iceberg.Properties{"init_catalog_tables": "false", "warehouse": "s3://distributed-probe/warehouse", iceio.S3EndpointURL: s3, iceio.S3Region: "us-east-1", iceio.S3AccessKeyID: "distributed-probe", iceio.S3SecretAccessKey: "local-distributed-only", iceio.S3ForceVirtualAddressing: "false"}}
	p.Catalog, err = sqlcat.NewCatalog("distributed", db, sqlcat.Postgres, p.Props)
	if err != nil {
		db.Close()
		return nil, err
	}
	return p, nil
}

func (p *Plane) Bootstrap(ctx context.Context) error {
	_, err := p.DB.ExecContext(ctx, guardSQL+collectionSQL+profileJobsSQL+profileUnitsSQL+profileCollectionPagesSQL+collectionAdmissionSQL+catalogSQL+catalogSearchSQL+catalogPublishedSQL+projectionCoverageSQL+querySpaceSQL+lifecycleSQL+querySpacePinSQL+maintenanceSQL+splitSQL+partitionRebuildSQL+domainMigrationSQL+ingestMaintenanceSQL)
	return err
}

func (p *Plane) Create(ctx context.Context, ns string) (map[string]string, error) {
	if !namespacePattern.MatchString(ns) {
		return nil, errors.New("fixture namespace required")
	}
	if err := p.Catalog.CreateNamespace(ctx, table.Identifier{ns}, nil); err != nil {
		return nil, err
	}
	bases := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		t, err := p.Catalog.CreateTable(ctx, table.Identifier{ns, stage}, schema(stage), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": "8388608"}))
		if err != nil {
			return nil, err
		}
		bases[stage] = t.MetadataLocation()
	}
	_, err := p.DB.ExecContext(ctx, "INSERT INTO qualification.file_domains(namespace,epoch,raw_location,items_location) VALUES($1,1,$2,$3)", ns, bases["raw"], bases["items"])
	return bases, err
}

// Claim serializes against the actual catalog commit, not a preflight query.
// Only after this completes can absence of a receipt authorize a new attempt.
func (p *Plane) Claim(ctx context.Context, ns string) (int64, error) {
	var epoch int64
	err := p.DB.QueryRowContext(ctx, "UPDATE qualification.file_domains SET epoch=epoch+1 WHERE namespace=$1 RETURNING epoch", ns).Scan(&epoch)
	return epoch, err
}

func (p *Plane) intent(ctx context.Context, plan Plan, stage string, epoch int64, digest string) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var owner int64
	if err = tx.QueryRowContext(ctx, "SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE", plan.Namespace).Scan(&owner); err != nil {
		return err
	}
	if owner != epoch {
		return errors.New("stale owner")
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_intents VALUES($1,$2,$3,$4,$5,$6)
 ON CONFLICT(namespace,operation,stage) DO UPDATE SET epoch=excluded.epoch
 WHERE NOT file_intents.closed AND file_intents.base=excluded.base AND file_intents.digest=excluded.digest
 AND NOT EXISTS(SELECT 1 FROM qualification.file_receipts r WHERE r.namespace=$1 AND r.operation=$2 AND r.stage=$3)`, plan.Namespace, plan.Operation, stage, epoch, plan.Base[stage], digest)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("changed intent or already committed")
	}
	if err = bindRouteIntent(ctx, tx, plan); err != nil {
		return err
	}
	return tx.Commit()
}

type Prepared struct {
	Tx       *table.Transaction
	DB       *sql.DB
	Snapshot int64
	Files    *auditIO
}

func (p *Plane) Prepare(ctx context.Context, plan Plan, stage string, epoch int64) (out *Prepared, err error) {
	digest, err := plan.digest()
	if err != nil {
		return nil, err
	}
	return p.prepareRows(ctx, plan, stage, epoch, digest, func(rowSchema *iceberg.Schema) (any, []map[string]any, []string, error) {
		if !rowSchema.Equals(schema(stage)) && !rowSchema.Equals(sliceSchema(stage)) {
			return nil, nil, nil, errors.New("legacy writer schema")
		}
		keys, raw, items, err := plan.rows()
		if err != nil {
			return nil, nil, nil, err
		}
		keyFields := []string{"tenant", "id"}
		var keyRows any = keys
		if _, routed := rowSchema.FindFieldByName("slice"); routed {
			keyRows, err = p.routeRows(ctx, plan, keys, raw, items)
			if err != nil {
				return nil, nil, nil, err
			}
			keyFields = append(keyFields, "slice")
		}
		rows := raw
		if stage == "items" {
			rows = items
		}
		return keyRows, rows, keyFields, nil
	})
}

// Materialization differs between the legacy fixture and collection writer;
// the actual catalog commit, immutable receipt and publication fence are shared.
func (p *Plane) prepareRows(ctx context.Context, plan Plan, stage string, epoch int64, digest string, materialize func(*iceberg.Schema) (any, []map[string]any, []string, error)) (out *Prepared, err error) {
	if stage != "raw" && stage != "items" {
		return nil, errors.New("invalid stage")
	}
	if err = p.intent(ctx, plan, stage, epoch, digest); err != nil {
		return nil, err
	}
	cfg, err := pgx.ParseConfig(p.DSN)
	if err != nil {
		return nil, err
	}
	cfg.RuntimeParams["fileplane.operation"] = plan.Operation
	cfg.RuntimeParams["fileplane.epoch"] = strconv.FormatInt(epoch, 10)
	cfg.RuntimeParams["fileplane.digest"] = digest
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(1)
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	cat, err := sqlcat.NewCatalog("distributed", db, sqlcat.Postgres, p.Props)
	if err != nil {
		return nil, err
	}
	tbl, err := cat.LoadTable(ctx, table.Identifier{plan.Namespace, stage})
	if err != nil {
		return nil, err
	}
	if tbl.MetadataLocation() != plan.Base[stage] {
		return nil, errors.New("stale prepared base")
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, err
	}
	audit := &auditIO{WriteFileIO: fs.(iceio.WriteFileIO)}
	var committer table.CatalogIO = cat
	if p.commitHook != nil {
		committer = p.commitHook(committer)
	}
	tbl = table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(context.Context) (iceio.IO, error) { return audit, nil }, committer)
	tx := tbl.NewTransaction()
	props := iceberg.Properties{"fileplane.operation": plan.Operation, "fileplane.digest": digest, "fileplane.stage": stage, "fileplane.base": plan.Base[stage]}
	rowSchema := tbl.Schema()
	keyRows, rows, keyFields, err := materialize(rowSchema)
	if err != nil {
		return nil, err
	}
	var equalityIDs []int
	for _, name := range keyFields {
		field, ok := rowSchema.FindFieldByName(name)
		if !ok {
			return nil, errors.New("missing equality key field")
		}
		equalityIDs = append(equalityIDs, field.ID)
	}
	keySchema, err := rowSchema.Select(true, keyFields...)
	if err != nil {
		return nil, err
	}
	kr, err := record(keySchema, keyRows)
	if err != nil {
		return nil, err
	}
	defer kr.Release()
	// Equality deletes cover prior rows using the materializer's complete identity.
	// No existing-parent or array-location lookup is needed for this experiment.
	deletes, err := tx.WriteEqualityDeletes(ctx, equalityIDs, array.IterFromReader(kr))
	if err != nil {
		return nil, err
	}
	if err = tx.NewRowDelta(props).AddDeletes(deletes...).Commit(ctx); err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		r, err := record(rowSchema, rows)
		if err != nil {
			return nil, err
		}
		defer r.Release()
		if err = tx.Append(ctx, r, props); err != nil {
			return nil, err
		}
	}
	staged, err := tx.StagedTable()
	if err != nil {
		return nil, err
	}
	if err = audit.Verify(); err != nil {
		return nil, err
	}
	return &Prepared{tx, db, staged.CurrentSnapshot().SnapshotID, audit}, nil
}

func record(s *iceberg.Schema, rows any) (array.RecordReader, error) {
	as, err := table.SchemaToArrowSchema(s, nil, true, false)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(rows)
	if err != nil {
		return nil, err
	}
	r, _, err := array.RecordFromJSON(memory.DefaultAllocator, as, strings.NewReader(string(b)))
	if err != nil {
		return nil, err
	}
	defer r.Release()
	return array.NewRecordReader(as, []arrow.RecordBatch{r})
}

// Recover uses a primary-key lookup plus the exact committed metadata object.
// It never scans query history or all data/snapshots and never guesses "latest".
func (p *Plane) Recover(ctx context.Context, plan Plan, stage string) (*table.Table, error) {
	digest, err := plan.digest()
	if err != nil {
		return nil, err
	}
	return p.recoverDigest(ctx, plan, stage, digest)
}

func (p *Plane) recoverDigest(ctx context.Context, plan Plan, stage, digest string) (*table.Table, error) {
	if stage != "raw" && stage != "items" {
		return nil, errors.New("recovery stage")
	}
	var loc, gotDigest, base string
	err := p.DB.QueryRowContext(ctx, "SELECT metadata_location,digest,base FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2 AND stage=$3", plan.Namespace, plan.Operation, stage).Scan(&loc, &gotDigest, &base)
	if err != nil {
		return nil, err
	}
	if gotDigest != digest || base != plan.Base[stage] {
		return nil, errors.New("receipt binding mismatch")
	}
	tbl, err := table.NewFromLocation(ctx, table.Identifier{plan.Namespace, stage}, loc, func(ctx context.Context) (iceio.IO, error) { return iceio.LoadFS(ctx, p.Props, loc) }, p.Catalog)
	if err != nil {
		return nil, err
	}
	s := tbl.CurrentSnapshot()
	if s == nil || s.Summary == nil {
		return nil, errors.New("missing committed snapshot")
	}
	props := s.Summary.Properties
	if props["fileplane.operation"] != plan.Operation || props["fileplane.digest"] != digest || props["fileplane.stage"] != stage || props["fileplane.base"] != base {
		return nil, errors.New("snapshot receipt mismatch")
	}
	return tbl, nil
}

func (p *Plane) Publish(ctx context.Context, plan Plan, epoch int64) error {
	digest, err := plan.digest()
	if err != nil {
		return err
	}
	return p.publishDigest(ctx, plan, epoch, digest)
}

func (p *Plane) publishDigest(ctx context.Context, plan Plan, epoch int64, digest string) error {
	return p.publishDigestExtra(ctx, plan, epoch, digest, nil)
}

func (p *Plane) publishDigestExtra(ctx context.Context, plan Plan, epoch int64, digest string, extra func(*sql.Tx) error) error {
	raw, err := p.recoverDigest(ctx, plan, "raw", digest)
	if err != nil {
		return err
	}
	items, err := p.recoverDigest(ctx, plan, "items", digest)
	if err != nil {
		return err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_domains SET published_op=$2,active_op=NULL,raw_snapshot=$3,items_snapshot=$4,raw_location=$8,items_location=$9 WHERE namespace=$1 AND epoch=$5 AND active_op=$2 AND published_op IS DISTINCT FROM $2 AND raw_location=$6 AND items_location=$7`, plan.Namespace, plan.Operation, raw.CurrentSnapshot().SnapshotID, items.CurrentSnapshot().SnapshotID, epoch, plan.Base["raw"], plan.Base["items"], raw.MetadataLocation(), items.MetadataLocation())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("publication fence or duplicate")
	}
	if extra != nil {
		if err = extra(tx); err != nil {
			return err
		}
	}
	return tx.Commit()
}
