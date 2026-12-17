package lakecontract

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"sync"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Test-only passive observation. It neither authorizes cuts nor feeds metadata
// to the planner. Native snapshot membership is resolved AFTER timed traffic.
type ingestEvidence struct {
	mu        sync.Mutex
	tables    map[string]string
	native    map[string]map[string]lakerecords.TableSnapshot
	published map[string]map[int64]string
	err       error
}

func ingestTable(col string) string {
	b, _ := json.Marshal([]string{"acceptance-primary", col})
	h := sha256.Sum256(b)
	return fmt.Sprintf("c_%x", h[:28])
}

// Independently reproduce the versioned opaque identity contract, not query SQL.
func ingestSource(col string, snap lakerecords.TableSnapshot) string {
	b, _ := json.Marshal(struct {
		Collection jsonprofile.Collection
		Version    string
		TableUUID  string
		SnapshotID int64
	}{jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: col}, "iceberg-schema-source-v3", snap.TableUUID, snap.SnapshotID})
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func newIngestEvidence(collections ...string) *ingestEvidence {
	e := &ingestEvidence{tables: map[string]string{}, native: map[string]map[string]lakerecords.TableSnapshot{}, published: map[string]map[int64]string{}}
	if len(collections) == 0 {
		collections = []string{"parcels", "routes", "teams"}
	}
	for _, col := range collections {
		e.tables[ingestTable(col)] = col
		e.native[col] = map[string]lakerecords.TableSnapshot{}
		e.published[col] = map[int64]string{}
	}
	return e
}

func (e *ingestEvidence) loader(load lakerecords.LoadTableSnapshot) lakerecords.LoadTableSnapshot {
	return func(ctx context.Context, table string) (lakerecords.TableSnapshot, error) {
		s, err := load(ctx, table)
		if col := e.tables[table]; err == nil && col != "" {
			e.mu.Lock()
			e.native[col][ingestSource(col, s)] = s
			e.mu.Unlock()
		}
		return s, err
	}
}

func (e *ingestEvidence) schema(c jsonprofile.Collection, g collectionapi.Schema) {
	if c.TenantID != "acceptance-primary" || g.Generation < 1 || !g.Complete || g.CatalogSource == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if sources := e.published[c.CollectionID]; sources != nil {
		if prior := sources[g.Generation]; prior != "" && prior != g.CatalogSource {
			e.err = fmt.Errorf("generation changed source identity")
		}
		sources[g.Generation] = g.CatalogSource
	}
}

type ingestVersion struct{ raw, op string }
type ingestHistory map[string]map[string]map[int64]ingestVersion
type ingestMinimum map[string]map[string]int64

// Caller holds e.mu. A published metadata generation need not describe the
// latest captured data population; neither identity may be invented.
func (e *ingestEvidence) binding(col string, generation int64, source string) (lakerecords.TableSnapshot, error) {
	if e.published[col][generation] == "" || source == "" {
		return lakerecords.TableSnapshot{}, fmt.Errorf("unobserved published binding: %s/%d", col, generation)
	}
	snap, ok := e.native[col][source]
	if !ok {
		return lakerecords.TableSnapshot{}, fmt.Errorf("unobserved native source: %s", col)
	}
	return snap, nil
}

func ingestValidateRow(v ingestVersion, exists, duplicate, deleted bool, tenant, collection, col, op string, rev, minimum int64, raw []byte) error {
	if !exists || duplicate || deleted || tenant != "acceptance-primary" || collection != col || rev < minimum || string(raw) != v.raw || (v.op != "" && op != v.op) {
		return fmt.Errorf("native/input identity, bytes or receipt visibility mismatch")
	}
	return nil
}

func (e *ingestEvidence) grade(ctx context.Context, db *sql.DB, history ingestHistory, name string, out collectionapi.QuestionResult, minimum ingestMinimum, opaque bool) error {
	if out.Result == nil {
		return fmt.Errorf("missing result")
	}
	ledger, err := e.snapshotRecords(ctx, db, history, out, minimum)
	if err != nil {
		return err
	}
	return (&wideSustained{ledger: ledger, opaque: opaque}).grade(name, out, nil)
}

// snapshotRecords independently resolves every source vector returned by a
// question to its immutable native Iceberg snapshot, then validates every row
// against the bytes and revisions admitted by the test. It is shared by the
// older wide fixture and release fixtures whose exact result oracle differs.
func (e *ingestEvidence) snapshotRecords(ctx context.Context, db *sql.DB, history ingestHistory, out collectionapi.QuestionResult, minimum ingestMinimum) (map[string]map[string]wideSource, error) {
	if out.Result == nil {
		return nil, fmt.Errorf("missing result")
	}
	e.mu.Lock()
	defer e.mu.Unlock() // traffic has ended; keep the observer race-safe regardless
	if e.err != nil {
		return nil, e.err
	}
	ledger := map[string]map[string]wideSource{}
	for _, binding := range out.Result.Collections {
		col := binding.Collection
		// Metadata generation and execution snapshot are independent: inference
		// may lag compatible writes. Require an observed published generation AND
		// an observed native data cut; then grade that cut against submitted bytes
		// and receipt minima below, never against the older profile's population.
		snap, err := e.binding(col, binding.Generation, binding.Source)
		if err != nil {
			return nil, err
		}
		rows, err := db.QueryContext(ctx, `SELECT tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes FROM iceberg_scan(?,snapshot_from_id:=?)`, snap.MetadataLocation, snap.SnapshotID)
		if err != nil {
			return nil, err
		}
		state := map[string]string{}
		missing := maps.Clone(minimum[col])
		for rows.Next() {
			var tenant, collection, id, op string
			var rev int64
			var deleted bool
			var raw []byte
			if err = rows.Scan(&tenant, &collection, &id, &rev, &op, &deleted, &raw); err != nil {
				break
			}
			v, exists := history[col][id][rev]
			_, duplicate := state[id]
			if err = ingestValidateRow(v, exists, duplicate, deleted, tenant, collection, col, op, rev, minimum[col][id], raw); err != nil {
				break
			}
			state[id] = v.raw // expected values come from original submitted bytes
			delete(missing, id)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return nil, err
		}
		if len(missing) != 0 || len(state) != len(history[col]) {
			return nil, fmt.Errorf("native snapshot omitted known records")
		}
		if ledger[col] != nil {
			return nil, fmt.Errorf("duplicate result collection")
		}
		ledger[col] = map[string]wideSource{binding.Source: {generation: binding.Generation, docs: state}}
	}
	return ledger, nil
}

func TestIngestBindingAllowsObservedProfileLag(t *testing.T) {
	e := newIngestEvidence("parcels")
	e.published["parcels"][7] = "old-profile"
	e.native["parcels"]["new-data"] = lakerecords.TableSnapshot{SnapshotID: 8}
	if snap, err := e.binding("parcels", 7, "new-data"); err != nil || snap.SnapshotID != 8 {
		t.Fatal(snap, err)
	}
	for _, tc := range []struct {
		col        string
		generation int64
		source     string
	}{
		{"parcels", 8, "new-data"}, {"parcels", 7, "invented"}, {"parcels", 7, ""}, {"other", 7, "new-data"},
	} {
		if _, err := e.binding(tc.col, tc.generation, tc.source); err == nil {
			t.Fatal("unobserved identity accepted", tc)
		}
	}
}

func ingestCompleted(ctx context.Context, db *sql.DB, namespace string) (ingestMinimum, error) {
	rows, err := db.QueryContext(ctx, `SELECT c.collection,h.record_id,max(r.revision)
FROM lake_admission.receipts r JOIN lake_admission.collections c USING(namespace,scope)
JOIN lake_admission.heads h USING(namespace,scope,record_hash)
WHERE r.namespace=$1 AND c.tenant='acceptance-primary' AND r.complete
GROUP BY c.collection,h.record_id`, namespace)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := ingestMinimum{}
	for rows.Next() {
		var col, id string
		var rev int64
		if err = rows.Scan(&col, &id, &rev); err != nil {
			return nil, err
		}
		if out[col] == nil {
			out[col] = map[string]int64{}
		}
		out[col][id] = rev
	}
	return out, rows.Err()
}

func TestIngestEvidenceObservations(t *testing.T) {
	e := newIngestEvidence()
	snap := lakerecords.TableSnapshot{TableUUID: "fixture", SnapshotID: 7, MetadataLocation: "s3://fixture/v1.metadata.json"}
	load := e.loader(func(context.Context, string) (lakerecords.TableSnapshot, error) { return snap, nil })
	_, _ = load(context.Background(), ingestTable("parcels"))
	source := ingestSource("parcels", snap)
	e.schema(jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "parcels"}, collectionapi.Schema{Generation: 3, Complete: true, Source: "newer-unprofiled", CatalogSource: source})
	if e.native["parcels"][source].SnapshotID != 7 || e.published["parcels"][3] != source || e.err != nil {
		t.Fatal("observation mixed current and published sources")
	}
	e.schema(jsonprofile.Collection{TenantID: "other", CollectionID: "parcels"}, collectionapi.Schema{Generation: 3, Complete: true, CatalogSource: "wrong"})
	if e.err != nil {
		t.Fatal("wrong tenant recorded")
	}
	e.schema(jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "parcels"}, collectionapi.Schema{Generation: 3, Complete: true, CatalogSource: "changed"})
	if e.err == nil {
		t.Fatal("same-generation source change accepted")
	}
}

func TestIngestRowOracleRejectsCorruption(t *testing.T) {
	v := ingestVersion{raw: ` {"n":9007199254740993}`, op: "operation"}
	for _, name := range []string{"valid", "missing", "duplicate", "deleted", "tenant", "collection", "operation", "stale", "bytes"} {
		t.Run(name, func(t *testing.T) {
			exists, duplicate, deleted := true, false, false
			tenant, col, op := "acceptance-primary", "parcels", "operation"
			rev := int64(2)
			raw := []byte(v.raw)
			switch name {
			case "missing":
				exists = false
			case "duplicate":
				duplicate = true
			case "deleted":
				deleted = true
			case "tenant":
				tenant = "other"
			case "collection":
				col = "other"
			case "operation":
				op = "other"
			case "stale":
				rev = 1
			case "bytes":
				raw = []byte(`{"n":9007199254740992}`)
			}
			err := ingestValidateRow(v, exists, duplicate, deleted, tenant, col, "parcels", op, rev, 2, raw)
			if (err == nil) != (name == "valid") {
				t.Fatal("incorrect oracle acceptance", err)
			}
		})
	}
}
