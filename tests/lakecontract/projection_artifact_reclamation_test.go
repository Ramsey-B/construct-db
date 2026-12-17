package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

func TestLakeProjectionArtifactReclamation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, db, _, a, c := projectedQueueFixture(t)
	load := lakeQueryLoader(t, warehouse)
	reader, err := lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	first := newQueueWrite(t, a, c, "device", `{"name":"old","version":1}`)
	publishQueue(t, a, first)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	if worked, stepErr := a.ProjectionArtifactStep(ctx, reader); stepErr != nil || !worked {
		t.Fatal("first projection artifact", worked, stepErr)
	}
	oldCut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var oldLocation string
	if err = db.QueryRowContext(ctx, `SELECT p.artifact_location FROM lake_admission.query_pins p
JOIN lake_admission.collections c USING(namespace,scope)
WHERE p.namespace=$1 AND c.tenant=$2 AND c.collection=$3 AND p.until_at>clock_timestamp() AND p.artifact_location IS NOT NULL`, warehouse, c.TenantID, c.CollectionID).Scan(&oldLocation); err != nil {
		t.Fatal("old cut did not pin its exact artifact", err)
	}

	second := newQueueWrite(t, a, c, "device", `{"name":"new","version":2}`)
	publishQueue(t, a, second)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	if worked, stepErr := a.ProjectionArtifactStep(ctx, reader); stepErr != nil || !worked {
		t.Fatal("replacement projection artifact", worked, stepErr)
	}
	var currentLocation, oldState, currentState string
	if err = db.QueryRowContext(ctx, `SELECT a.location,
 (SELECT state FROM lake_admission.projection_artifact_objects o WHERE o.namespace=a.namespace AND o.location=$2),
 (SELECT state FROM lake_admission.projection_artifact_objects o WHERE o.namespace=a.namespace AND o.location=a.location)
FROM lake_admission.projection_artifacts a JOIN lake_admission.collections c USING(namespace,scope)
WHERE a.namespace=$1 AND c.tenant=$3 AND c.collection=$4`, warehouse, oldLocation, c.TenantID, c.CollectionID).Scan(&currentLocation, &oldState, &currentState); err != nil {
		t.Fatal(err)
	}
	if currentLocation == oldLocation || oldState != "reclaim" || currentState != "current" {
		t.Fatal("replacement did not preserve exact old/new ownership", oldLocation, currentLocation, oldState, currentState)
	}

	binary := os.Getenv("LAKE_MAINTENANCE_BINARY")
	if binary == "" {
		binary = "/usr/local/bin/lake-compact"
	}
	environment := []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestStorageProfileEndpoint(), "LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion()}
	if lakeTestS3Flavor() != "aws" {
		environment = append(environment, "LAKE_MAINTENANCE_S3_KEY="+lakeTestAccessKey(), "LAKE_MAINTENANCE_S3_SECRET="+lakeTestSecretKey())
	}
	command, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{
		Binary: binary, Catalog: lakeTestCatalogEndpoint() + "/catalog", Warehouse: warehouse, Namespace: "generic",
		Env: environment,
	}, load)
	if err != nil {
		t.Fatal(err)
	}
	defer command.Close()
	if worked, reclaimErr := a.ProjectionArtifactReclamationStep(ctx, command); reclaimErr != nil || worked {
		t.Fatal("live cut did not block exact old artifact reclamation", worked, reclaimErr)
	}

	catalog := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{
		c.CollectionID: {Fields: map[string]lakerecords.QueryField{"name": {Path: []string{"name"}, Type: "string"}}},
	}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records", Predicates: []lakerecords.QueryPredicate{{Side: "left", Field: "name", Op: "eq", Value: json.RawMessage(`"old"`)}}}
	result, err := reader.Execute(ctx, oldCut, catalog, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 1 << 20})
	if err != nil || len(result.Records) != 1 || !strings.Contains(result.Strategy, "_artifact") || result.Records[0].Raw != string(first.Raw) {
		t.Fatal("old protected cut lost its artifact", result, err)
	}
	if err = reader.ReleaseCut(ctx, oldCut); err != nil {
		t.Fatal(err)
	}
	if worked, reclaimErr := a.ProjectionArtifactReclamationStep(ctx, command); reclaimErr != nil || !worked {
		t.Fatal("released old artifact was not reclaimed", worked, reclaimErr)
	}
	var oldRows, currentRows int
	if err = db.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2),
 (SELECT count(*) FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$3)`, warehouse, oldLocation, currentLocation).Scan(&oldRows, &currentRows); err != nil {
		t.Fatal(err)
	}
	if oldRows != 0 || currentRows != 1 {
		t.Fatal("reclamation removed wrong registry object", oldRows, currentRows)
	}
	fresh, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.ReleaseCut(ctx, fresh)
	plan.Predicates[0].Value = json.RawMessage(`"new"`)
	result, err = reader.Execute(ctx, fresh, catalog, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 1 << 20})
	if err != nil || len(result.Records) != 1 || !strings.Contains(result.Strategy, "_artifact") || result.Records[0].Raw != string(second.Raw) {
		t.Fatal("current artifact changed during old-object cleanup", result, err)
	}
	t.Logf("PROJECTION_RECLAMATION_RESULT protected_old_query=true exact_old_deleted=true current_preserved=true old=%s current=%s", oldLocation, currentLocation)
}
