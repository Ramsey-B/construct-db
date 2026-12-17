package collectionhost

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestMaintenanceConfiguration(t *testing.T) {
	if envConfig(t, nil).RequestedMaintenance {
		t.Fatal("maintenance enabled implicitly")
	}
	c := envConfig(t, map[string]string{"COLLECTION_MAINTENANCE_WORKER": "requested"})
	if c.AutomaticMaintenance {
		t.Fatal("requested mode enabled discovery")
	}
	automatic := envConfig(t, map[string]string{"COLLECTION_MAINTENANCE_WORKER": "automatic"})
	if !automatic.AutomaticMaintenance || !automatic.RequestedMaintenance {
		t.Fatal("automatic mode missing executor")
	}
	automatic.DisableBackgroundWorkers = true
	automatic.MaintenanceBinary = "/does-not-exist/compactor"
	if worker, close, err := automatic.openMaintenance(nil, nil, nil); worker != nil || close == nil || err != nil {
		t.Fatal("API-only role constructed automatic workers", err)
	}
	if !c.RequestedMaintenance || c.MaintenanceBinary != "/usr/local/bin/lake-compact" {
		t.Fatal("missing explicit executor")
	}
	for key, value := range map[string]string{
		"COLLECTION_MAINTENANCE_WORKER": "all",
		"COLLECTION_MAINTENANCE_BINARY": "lake-compact",
	} {
		_, err := FromEnv(func(k string) string {
			if k == key {
				return value
			}
			return ""
		})
		if err == nil {
			t.Fatal("invalid configuration accepted", key)
		}
	}
	c.MaintenanceBinary = "/does-not-exist/compactor"
	if _, _, err := c.openMaintenance(nil, nil, nil); err == nil {
		t.Fatal("missing enabled artifact accepted")
	}
	backgroundOff := envConfig(t, nil)
	backgroundOff.DisableBackgroundWorkers = true
	backgroundOff.MaintenanceBinary = "/does-not-exist/compactor"
	if worker, close, err := backgroundOff.openMaintenance(nil, nil, nil); err != nil || worker != nil || close == nil {
		t.Fatal("API-only role constructed maintenance dependencies", err)
	}
	reclaim := envConfig(t, map[string]string{"COLLECTION_SCALAR_PROJECTIONS": "0"})
	if reclaim.RequestedMaintenance || reclaim.ScalarProjections != 0 {
		t.Fatal("invalid default reclamation fixture")
	}
	reclaim.MaintenanceBinary = "/does-not-exist/compactor"
	if _, _, err := reclaim.openMaintenance(nil, nil, nil); err == nil {
		t.Fatal("existing scalar artifact reclamation silently disabled without executor")
	}
	reclaim.MaintenanceBinary = "/usr/bin/true"
	worker, close, err := reclaim.openMaintenance(nil, nil, nil)
	if err != nil || worker == nil || close == nil {
		t.Fatal("core artifact reclaimer did not start with optional compaction disabled", err)
	}
	close()
	reclaim.TrinoQueries = true
	if _, _, err := reclaim.openMaintenance(nil, nil, nil); err == nil {
		t.Fatal("Trino cleaner started without its qualified registration/retirement adapter")
	}
	reclaim.DisableBackgroundWorkers = true
	if worker, close, err := reclaim.openMaintenance(nil, nil, nil); err != nil || worker != nil || close == nil {
		t.Fatal("API-only Trino replica constructed a registration worker", err)
	}
	config := c.maintenanceConfig()
	want := []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + c.S3Endpoint,
		"LAKE_MAINTENANCE_S3_REGION=" + c.Region, "LAKE_MAINTENANCE_S3_KEY=" + c.AccessKey,
		"LAKE_MAINTENANCE_S3_SECRET=" + c.SecretKey}
	if !config.ReuseProcess || !reflect.DeepEqual(config.Env, want) || config.Catalog != c.CatalogURL+"/catalog" {
		t.Fatal("trusted execution configuration changed")
	}
}

func TestJoinedWorkerDrain(t *testing.T) {
	if joinWorkers(nil, nil) != nil {
		t.Fatal("empty worker should stay optional")
	}
	want := errors.New("worker failure")
	cleaned := make(chan struct{})
	worker := joinWorkers(nil, func(context.Context) error { return want }, func(ctx context.Context) error {
		<-ctx.Done()
		close(cleaned)
		return ctx.Err()
	})
	done := make(chan error, 1)
	go func() { done <- worker(context.Background()) }()
	select {
	case err := <-done:
		if !errors.Is(err, want) || !errors.Is(err, context.Canceled) {
			t.Fatal("errors hidden", err)
		}
	case <-time.After(time.Second):
		t.Fatal("sibling not canceled")
	}
	select {
	case <-cleaned:
	default:
		t.Fatal("returned before cleanup")
	}
}
