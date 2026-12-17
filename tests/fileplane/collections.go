package fileplane

// Collection-aware raw storage on the candidate file plane. This is not yet an
// HTTP API. The legacy items stage stays empty; fresh projected domains opt in.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"unicode/utf8"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

type CollectionMutation struct {
	Tenant     string `json:"tenant"`
	Collection string `json:"collection"`
	ID         string `json:"id"`
	Revision   int64  `json:"revision"`
	Body       string `json:"body"`
	Delete     bool   `json:"delete"`
}

type CollectionPlan struct {
	Namespace string               `json:"namespace"`
	Operation string               `json:"operation"`
	Base      map[string]string    `json:"base"`
	Mutations []CollectionMutation `json:"mutations"`
}

func (m CollectionMutation) key() jsonprofile.RecordKey {
	return jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: m.Tenant, CollectionID: m.Collection}, RecordID: m.ID}
}

func (p CollectionPlan) binding() Plan {
	return Plan{Namespace: p.Namespace, Operation: p.Operation, Base: p.Base}
}

func (p CollectionPlan) mutations() ([]CollectionMutation, error) {
	if len(p.Mutations) == 0 || len(p.Mutations) > 4096 {
		return nil, errors.New("collection operation count budget")
	}
	latest := map[jsonprofile.RecordKey]CollectionMutation{}
	bytes := 0
	for _, m := range p.Mutations {
		bytes += len(m.Tenant) + len(m.Collection) + len(m.ID) + len(m.Body)
		if _, err := m.key().Encoding(); err != nil {
			return nil, err
		}
		if bytes > 4<<20 || m.Revision <= 0 || !utf8.ValidString(m.Body) {
			return nil, errors.New("collection input budget or revision")
		}
		if m.Delete {
			if m.Body != "" {
				return nil, errors.New("delete carries body")
			}
		} else if !json.Valid([]byte(m.Body)) {
			return nil, errors.New("invalid JSON")
		}
		if prev, ok := latest[m.key()]; ok && m.Revision <= prev.Revision {
			return nil, errors.New("non-increasing in-batch revision")
		}
		latest[m.key()] = m
	}
	out := make([]CollectionMutation, 0, len(latest))
	for _, m := range latest {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Tenant != b.Tenant {
			return a.Tenant < b.Tenant
		}
		if a.Collection != b.Collection {
			return a.Collection < b.Collection
		}
		return a.ID < b.ID
	})
	return out, nil
}

func (p CollectionPlan) digest() (string, error) {
	if !namespacePattern.MatchString(p.Namespace) || p.Operation == "" || len(p.Operation) > 128 || !utf8.ValidString(p.Operation) || p.Base["raw"] == "" || p.Base["items"] == "" {
		return "", errors.New("collection plan binding")
	}
	if _, err := p.mutations(); err != nil {
		return "", err
	}
	b, err := json.Marshal(struct {
		Protocol string
		Plan     CollectionPlan
	}{"collection-fileplane-v1", p})
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

// Lengths are UTF-8 byte lengths in both Go and SQL, not character counts.
// Tenant is already a separate directory key. Caller IDs remain unchanged.
func collectionRouteHash(collection, id string) string {
	return routeHash(fmt.Sprintf("%d:%s%d:%s", len(collection), collection, len(id), id))
}

const collectionRouteSQL = "lower(to_hex(sha256(to_utf8(concat(cast(length(to_utf8(collection)) AS varchar), ':', collection, cast(length(to_utf8(id)) AS varchar), ':', id)))))"

func collectionSchema(stage string) *iceberg.Schema {
	f := []iceberg.NestedField{{ID: 1, Name: "tenant", Type: iceberg.PrimitiveTypes.String, Required: true}, {ID: 2, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true}, {ID: 3, Name: "revision", Type: iceberg.PrimitiveTypes.Int64, Required: true}}
	if stage == "raw" {
		f = append(f, iceberg.NestedField{ID: 4, Name: "body", Type: iceberg.PrimitiveTypes.String, Required: true})
	}
	for _, name := range []string{"collection", "route_key", "slice"} {
		f = append(f, iceberg.NestedField{ID: len(f) + 1, Name: name, Type: iceberg.PrimitiveTypes.String, Required: true})
	}
	return iceberg.NewSchema(0, f...)
}

const collectionSQL = `CREATE TABLE IF NOT EXISTS qualification.file_collection_domains (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_domains
);
CREATE TABLE IF NOT EXISTS qualification.file_collections (
 namespace TEXT NOT NULL REFERENCES qualification.file_collection_domains,
 tenant TEXT NOT NULL, collection TEXT NOT NULL,
 PRIMARY KEY(namespace,tenant,collection)
);`

func (p *Plane) CreateCollectionDomain(ctx context.Context, ns string, tenants []string, depth int) (map[string]string, error) {
	return p.createCollectionDomain(ctx, ns, tenants, depth, false)
}

func (p *Plane) createCollectionDomain(ctx context.Context, ns string, tenants []string, depth int, projected bool) (map[string]string, error) {
	for _, tenant := range tenants {
		if err := (jsonprofile.Collection{TenantID: tenant, CollectionID: "validation"}).Validate(); err != nil {
			return nil, err
		}
	}
	if _, err := p.DB.ExecContext(ctx, collectionSQL); err != nil {
		return nil, err
	}
	layout := collectionSchema
	if projected {
		layout = projectedCollectionSchema
	}
	bases, err := p.createRoutedSchema(ctx, ns, tenants, depth, layout)
	if err != nil {
		return nil, err
	}
	_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_collection_domains VALUES($1)`, ns)
	if err != nil {
		return nil, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_collection_authority(namespace) VALUES($1)`, ns)
	if err != nil {
		return nil, err
	}
	// Enroll only at fresh domain creation: sparse catalog absence proofs must
	// never be inferred for pre-existing data whose writes were not tracked.
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_domains(namespace) VALUES($1)`, ns)
	if err != nil {
		return nil, err
	}
	return bases, tx.Commit()
}

// Bounded registry batches. No tables, files, or routing leaves per collection.
// Collection deletion/renaming is deliberately absent until its lifecycle exists.
func (p *Plane) RegisterCollections(ctx context.Context, ns string, scopes []jsonprofile.Collection) error {
	if !namespacePattern.MatchString(ns) || len(scopes) == 0 || len(scopes) > 256 {
		return errors.New("collection registry budget")
	}
	var tenants, collections []string
	for _, scope := range scopes {
		if err := scope.Validate(); err != nil {
			return err
		}
		tenants = append(tenants, scope.TenantID)
		collections = append(collections, scope.CollectionID)
	}
	// Routes remain in history after splits: an indexed existence check,
	// not a scan of every active leaf. There is no tenant offboarding yet.
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var missing bool
	// Registry changes must serialize with migration enrollment/activation, just
	// like writes; otherwise the checked projection set can change at cutover.
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return err
	}
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($2::text[]) v(t) WHERE NOT EXISTS(SELECT 1 FROM qualification.file_routes WHERE namespace=$1 AND tenant=v.t LIMIT 1))`, ns, tenants).Scan(&missing)
	if err != nil {
		return err
	}
	if missing {
		return errors.New("unregistered physical tenant")
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_collections SELECT $1,t,c FROM unnest($2::text[],$3::text[]) v(t,c) ON CONFLICT DO NOTHING`, ns, tenants, collections)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Plane) checkCollections(ctx context.Context, ns string, ms []CollectionMutation) error {
	for start := 0; start < len(ms); start += 64 {
		batch := ms[start:min(start+64, len(ms))]
		var tenants, collections []string
		for _, m := range batch {
			tenants = append(tenants, m.Tenant)
			collections = append(collections, m.Collection)
		}
		var missing bool
		err := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($2::text[],$3::text[]) v(t,c) WHERE NOT EXISTS(SELECT 1 FROM qualification.file_collections WHERE namespace=$1 AND tenant=v.t AND collection=v.c))`, ns, tenants, collections).Scan(&missing)
		if err != nil {
			return err
		}
		if missing {
			return errors.New("unregistered collection")
		}
	}
	return nil
}

func (p *Plane) PrepareCollection(ctx context.Context, plan CollectionPlan, stage string, epoch int64) (*Prepared, error) {
	digest, err := plan.digest()
	if err != nil {
		return nil, err
	}
	a, err := p.admitCollection(ctx, plan, epoch)
	if err != nil {
		return nil, err
	}
	if a.Receipt != nil {
		return nil, ErrCollectionCommitted
	}
	physical, err := a.physical(plan)
	if err != nil {
		return nil, err
	}
	ms := physical.Mutations
	if len(ms) == 0 {
		return nil, ErrCollectionNoPhysicalWork
	}
	return p.prepareRows(ctx, plan.binding(), stage, epoch, digest, func(s *iceberg.Schema) (any, []map[string]any, []string, error) {
		if !isCollectionSchema(s, stage) {
			return nil, nil, nil, errors.New("collection writer schema")
		}
		lookups := make([]routeLookup, len(ms))
		for i, m := range ms {
			lookups[i] = routeLookup{m.Tenant, collectionRouteHash(m.Collection, m.ID)}
		}
		routes, err := p.resolveWriteRoutes(ctx, plan.binding(), lookups)
		if err != nil {
			return nil, nil, nil, err
		}
		var keys, rows []map[string]any
		projected := stage == "items" && s.Equals(projectedCollectionSchema(stage))
		definitions := map[jsonprofile.Collection]StringProjection{}
		projectionBytes := 0
		var outcomes []projectionOutcome
		for i, m := range ms {
			keys = append(keys, map[string]any{"tenant": m.Tenant, "collection": m.Collection, "id": m.ID, "slice": routes[i]})
			if stage == "raw" && !m.Delete {
				rows = append(rows, map[string]any{"tenant": m.Tenant, "collection": m.Collection, "id": m.ID, "revision": m.Revision, "body": m.Body, "route_key": lookups[i].Hash, "slice": routes[i]})
			}
			if projected {
				scope := m.key().Collection
				d, found := definitions[scope]
				if !found {
					d, err = p.readStringProjection(ctx, plan.Namespace, scope)
					if err != nil {
						return nil, nil, nil, err
					}
					definitions[scope] = d
				}
				hash, _ := recordKeyHash(m.key())
				o := projectionOutcome{KeyHash: hash, Deleted: m.Delete}
				if d.validate() == nil {
					o.Fingerprint = d.fingerprint()
				}
				if !m.Delete {
					cells := d.rows(m, routes[i], min(128<<10, (4<<20)-projectionBytes))
					encoded, _ := json.Marshal(cells)
					projectionBytes += len(encoded)
					rows = append(rows, cells...)
					o.Complete = cells[0]["complete"] == true
				}
				outcomes = append(outcomes, o)
			}
		}
		if projected {
			if err = p.stageProjectionOutcomes(ctx, plan, epoch, outcomes); err != nil {
				return nil, nil, nil, err
			}
		}
		return keys, rows, []string{"tenant", "collection", "id", "slice"}, nil
	})
}

func (p *Plane) RecoverCollection(ctx context.Context, plan CollectionPlan, stage string) (*table.Table, error) {
	digest, err := plan.digest()
	if err != nil {
		return nil, err
	}
	return p.recoverDigest(ctx, plan.binding(), stage, digest)
}

func (p *Plane) PublishCollection(ctx context.Context, plan CollectionPlan, epoch int64) error {
	digest, err := plan.digest()
	if err != nil {
		return err
	}
	a, err := p.admitCollection(ctx, plan, epoch)
	if err != nil {
		return err
	}
	if a.Receipt != nil {
		return nil
	}
	physical, err := a.physical(plan)
	if err != nil {
		return err
	}
	if len(physical.Mutations) == 0 {
		return p.publishCollectionNoop(ctx, plan, a, epoch)
	}
	if err = p.migrationPublicationBudget(ctx, plan); err != nil {
		return err
	}
	if err = p.ingestPublicationBudget(ctx, plan); err != nil {
		return err
	}
	return p.publishDigestExtra(ctx, plan.binding(), epoch, digest, func(tx *sql.Tx) error { _, err := finishCollectionAdmission(ctx, tx, plan, a); return err })
}

type CollectionRecord struct {
	PayloadRevision int64
	LogicalRevision *int64
	Body            string
}

// The caller must retain its durable pin through completion. Raw results never
// pass through inference or reserialization. LIMIT is output, not scan admission.
func (p *Plane) ReadCollectionRecord(ctx context.Context, q *trino.Client, ns, reader string, key jsonprofile.RecordKey) (*CollectionRecord, error) {
	if !namespacePattern.MatchString(ns) {
		return nil, errors.New("collection namespace")
	}
	if _, err := key.Encoding(); err != nil {
		return nil, err
	}
	rows, err := p.DB.QueryContext(ctx, `SELECT p.raw_snapshot,r.slice FROM qualification.file_reader_pins p JOIN qualification.file_routes r ON r.namespace=p.namespace AND r.born<=p.route_version AND (r.retired IS NULL OR r.retired>p.route_version) WHERE p.namespace=$1 AND p.reader=$2 AND r.tenant=$3 AND r.prefix=ANY($4::text[])`, ns, reader, key.TenantID, hashPrefixes(collectionRouteHash(key.CollectionID, key.RecordID)))
	if err != nil {
		return nil, err
	}
	var snapshot int64
	var slice string
	count := 0
	for rows.Next() {
		count++
		if err = rows.Scan(&snapshot, &slice); err != nil {
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if count != 1 {
		return nil, errors.New("missing or ambiguous pinned collection route")
	}
	head, err := p.pinnedCollectionHead(ctx, ns, reader, key)
	if err != nil {
		return nil, err
	}
	if head != nil && head.Deleted {
		return nil, nil
	}
	result, err := q.Query(ctx, fmt.Sprintf("SELECT revision,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE slice=%s AND tenant=%s AND collection=%s AND id=%s LIMIT 2", ns, snapshot, sqlString(slice), sqlString(key.TenantID), sqlString(key.CollectionID), sqlString(key.RecordID)))
	if err != nil {
		return nil, err
	}
	if len(result.Rows) == 0 {
		if head != nil {
			return nil, errors.New("pinned live head missing payload")
		}
		return nil, nil
	}
	if len(result.Rows) != 1 || len(result.Rows[0]) != 2 {
		return nil, errors.New("duplicate or malformed collection result")
	}
	out := new(CollectionRecord)
	if err = json.Unmarshal(result.Rows[0][0], &out.PayloadRevision); err != nil {
		return nil, err
	}
	if err = json.Unmarshal(result.Rows[0][1], &out.Body); err != nil {
		return nil, err
	}
	if head != nil {
		if out.PayloadRevision != head.PayloadRevision || len(out.Body) != head.ContentBytes || routeHash(out.Body) != head.ContentHash {
			return nil, errors.New("pinned head/payload mismatch")
		}
		out.LogicalRevision = &head.Revision
	}
	return out, nil
}
