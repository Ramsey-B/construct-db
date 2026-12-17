package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type selectionInspectorFunc func(context.Context, jsonprofile.Collection) (MaintenanceLayout, error)

func (f selectionInspectorFunc) InspectMaintenance(ctx context.Context, c jsonprofile.Collection) (MaintenanceLayout, error) {
	return f(ctx, c)
}

// Control-plane tests only. Synthetic enrollment/claim faults are not bucket or
// throughput evidence; the separate hosted test uses real catalog metadata.
func TestMaintenanceSelectionControl(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	dsn := os.Getenv("LAKE_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("auto_control_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	enroll := func(id string) jsonprofile.Collection {
		c := jsonprofile.Collection{TenantID: "test", CollectionID: id}
		_, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	for i := 0; i < 65; i++ {
		enroll(fmt.Sprintf("page_%d", i))
	}
	probes := 0
	inspect := selectionInspectorFunc(func(context.Context, jsonprofile.Collection) (MaintenanceLayout, error) {
		probes++
		return MaintenanceLayout{MaintenanceBase{strings.Repeat("a", 36), 1}, 0}, nil
	})
	after := ""
	for turn := 0; turn < 66; turn++ {
		before := probes
		after, _, err = a.MaintenanceSelectionStep(ctx, inspect, after)
		if err != nil || probes-before > 1 {
			t.Fatal("unbounded inspection", err, probes-before)
		}
	}
	if probes != 65 || after != "" {
		t.Fatal("keyset coverage", probes, after)
	}
	for turn := 0; turn < 3; turn++ {
		after, _, err = a.MaintenanceSelectionStep(ctx, inspect, after)
		if err != nil {
			t.Fatal(err)
		}
	}
	if probes != 65 || after != "" {
		t.Fatal("idle pagination/probes", probes, after)
	}

	c := enroll("fenced")
	s, j, found, err := a.claimMaintenanceSelection(ctx, c)
	if err != nil || !found {
		t.Fatal("claim", found, err)
	}
	if _, _, again, err := a.claimMaintenanceSelection(ctx, c); err != nil || again {
		t.Fatal("duplicate scheduling claim", again, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.maintenance_selection SET attempt=attempt+1 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)); err != nil {
		t.Fatal(err)
	}
	layout := MaintenanceLayout{MaintenanceBase{strings.Repeat("a", 36), 1}, 8}
	if err = a.finishMaintenanceSelection(ctx, c, s, j, layout, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("stale decision committed", err)
	}
	if job, err := a.Maintenance(ctx, c); err != nil || job.Generation != 0 {
		t.Fatal("stale job enqueued", job, err)
	}

	c = enroll("atomic")
	s, j, found, err = a.claimMaintenanceSelection(ctx, c)
	if err != nil || !found {
		t.Fatal(found, err)
	}
	// An unpublished collection cannot reserve maintenance. Checkpoint advancement
	// must roll back with that failed enqueue, not strand a phantom prerequisite.
	if err = a.finishMaintenanceSelection(ctx, c, s, j, layout, nil); !errors.Is(err, ErrNotFound) {
		t.Fatal("unpublished enqueue", err)
	}
	var phase string
	var generation int64
	if err = db.QueryRowContext(ctx, `SELECT phase,generation FROM lake_admission.maintenance_selection WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&phase, &generation); err != nil || phase != "" || generation != 0 {
		t.Fatal("checkpoint advanced without job", phase, generation, err)
	}
	// Supply only a synthetic publication marker for this control transaction.
	_, err = db.ExecContext(ctx, `INSERT INTO lake_admission.heads(namespace,scope,record_hash,record_id,admitted_revision,published_revision,payload_revision) VALUES($1,$2,$3,'r',1,1,1)`, a.namespace, scopeKey(c), hashString("r"))
	if err != nil {
		t.Fatal(err)
	}
	if err = a.finishMaintenanceSelection(ctx, c, s, j, layout, nil); err != nil {
		t.Fatal(err)
	}
	if job, err := a.Maintenance(ctx, c); err != nil || job.Generation != 1 || job.Spec.Kind != "manifests" {
		t.Fatal("automatic prerequisite", job, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT phase,generation FROM lake_admission.maintenance_selection WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&phase, &generation); err != nil || phase != "manifests" || generation != 1 {
		t.Fatal("non-atomic checkpoint", phase, generation, err)
	}
	if err = a.finishMaintenanceSelection(ctx, c, s, j, layout, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("replayed stale decision duplicated job", err)
	}
	// A completed manifest prerequisite must advance without inspecting the 65
	// other collections, even when all their periodic audits are due.
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.maintenance_selection SET ready_at='-infinity' WHERE namespace=$1`, a.namespace)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.maintenance SET complete=true,active=false,table_uuid=$3,snapshot=1,result_snapshot=1,noop=true WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c), strings.Repeat("a", 36))
	if err != nil {
		t.Fatal(err)
	}
	priorProbes := probes
	if worked, err := a.maintenanceContinuationStep(ctx, inspect); !worked || err != nil || probes != priorProbes {
		t.Fatal("continuation waited for discovery or repeated prerequisite inspection", worked, err, probes)
	}
	if job, err := a.Maintenance(ctx, c); err != nil || job.Generation != 2 || job.Spec != (MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"}) {
		t.Fatal("continuation did not enqueue data", job, err)
	}
	if worked, err := a.maintenanceContinuationStep(ctx, inspect); worked || err != nil {
		t.Fatal("unfinished job advanced", worked, err)
	}
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.maintenance SET complete=true,active=false,table_uuid=$3,snapshot=1,result_snapshot=2,noop=false WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c), strings.Repeat("a", 36))
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.maintenance_selection SET ready_at='-infinity' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := a.maintenanceContinuationStep(ctx, inspect); !worked || err != nil || probes != priorProbes+1 {
		t.Fatal("bounded data continuation", worked, err, probes)
	}
	if err = db.QueryRowContext(ctx, `SELECT phase FROM lake_admission.maintenance_selection WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&phase); err != nil || phase != "" {
		t.Fatal("completed workflow remained in continuation queue", phase, err)
	}
	t.Log("PASS: bounded discovery, fenced atomic enqueue, and independent bounded continuation without catalog sweep")
}
