package lakecontract

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeDurableBackgroundWork(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("set LAKE_INTEGRATION=1")
	}
	db := queueControl(t)
	namespace := fmt.Sprintf("background-work-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	defaultPolicy, err := repo.GetAutomationPolicy(context.Background(), "tenant-a")
	if err != nil || !defaultPolicy.EnrichmentEnabled || !defaultPolicy.EmbeddingsEnabled || defaultPolicy.Revision != 0 {
		t.Fatal("default automation policy", defaultPolicy, err)
	}
	defaultPolicy.EnrichmentEnabled = false
	defaultPolicy.SamplesEnabled = false
	defaultPolicy.EmbeddingsEnabled = false
	savedPolicy, err := repo.SaveAutomationPolicy(context.Background(), "tenant-a", 0, defaultPolicy)
	if err != nil || savedPolicy.Revision != 1 {
		t.Fatal("save automation opt-out", savedPolicy, err)
	}
	if _, err = repo.SaveAutomationPolicy(context.Background(), "tenant-a", 0, defaultPolicy); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("automation policy CAS", err)
	}
	generated, err := repo.SaveGeneratedDescription(context.Background(), "tenant-a", 0, schemacatalog.Description{
		ID: "generated.devices", Scope: schemacatalog.DescriptionScope{Collections: []string{"devices"}},
		Text: "Managed endpoint inventory", Aliases: []string{"workstations"},
		Generated: true, Actor: "system-generated/test-model",
		Provenance: &schemacatalog.GeneratedDescriptionProvenance{
			Model: "test-model", PromptRevision: "enrichment-v1", InputRevision: "fingerprint-a",
		},
	})
	if err != nil || generated.Revision != 1 {
		t.Fatal("generated description", generated, err)
	}
	generated.Generated, generated.Provenance, generated.Aliases = false, nil, nil
	generated.Actor = "caller"
	if _, err = repo.SaveDescription(context.Background(), "tenant-a", 1, generated); !errors.Is(err, schemacatalog.ErrSearch) {
		t.Fatal("caller overwrote generated namespace", err)
	}
	for i := 0; i < 2; i++ {
		if err = repo.RecordWorkloadOutcome(context.Background(), "tenant-a", schemacatalog.WorkloadOutcome{
			Class: "abstained", Capability: "top_k", CollectionCount: 2,
			PlanFingerprint: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Latency:         time.Second,
		}); err != nil {
			t.Fatal(err)
		}
	}
	signals, err := repo.ListWorkloadSignals(context.Background(), "tenant-a", 10)
	if err != nil || len(signals) != 1 || signals[0].Count != 2 || signals[0].Capability != "top_k" {
		t.Fatal("privacy-bounded workload aggregation", signals, err)
	}
	for i := 0; i < 3; i++ {
		if err = repo.RecordWorkloadOutcome(context.Background(), "tenant-a", schemacatalog.WorkloadOutcome{
			Class: "answered", TargetCollection: "devices", CollectionCount: 1,
			PlanFingerprint: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Latency:         time.Second,
		}); err != nil {
			t.Fatal(err)
		}
	}
	nominations, err := repo.ListOptimizationNominations(context.Background(), "tenant-a", 3, 10)
	if err != nil || len(nominations) != 1 || nominations[0].Kind != "scalar_projection_candidate" || nominations[0].TargetCollection != "devices" {
		t.Fatal("typed physical nomination", nominations, err)
	}
	spec := func(tenant, revision string) backgroundwork.JobSpec {
		return backgroundwork.JobSpec{
			Tenant: tenant, Kind: "relationship-validation", HandlerVersion: 1,
			Target: "devices/users", PolicyRevision: "policy-1",
			Inputs: []backgroundwork.Revision{{Name: "source", Value: revision}},
			Required: backgroundwork.Budget{
				WallTime: time.Second, ScanBytes: 1024, MetadataReads: 4, OutputBytes: 1024,
			},
		}
	}
	first, err := repo.Enqueue(context.Background(), spec("tenant-a", "one"), 10, time.Now())
	if err != nil || !first.Created || first.Superseded != 0 {
		t.Fatal(first, err)
	}
	duplicate, err := repo.Enqueue(context.Background(), spec("tenant-a", "one"), 10, time.Now())
	if err != nil || duplicate.Created || duplicate.JobID != first.JobID {
		t.Fatal(duplicate, err)
	}
	newer, err := repo.Enqueue(context.Background(), spec("tenant-a", "two"), 10, time.Now())
	if err != nil || !newer.Created || newer.Superseded != 1 || newer.JobID == first.JobID {
		t.Fatal(newer, err)
	}
	other, err := repo.Enqueue(context.Background(), spec("tenant-b", "one"), 10, time.Now())
	if err != nil || !other.Created {
		t.Fatal(other, err)
	}

	claim, found, err := repo.Claim(context.Background(), time.Minute)
	if err != nil || !found || claim.Attempt != 1 {
		t.Fatal(claim, found, err)
	}
	sameTenant := spec(claim.Spec.Tenant, "independent")
	sameTenant.Target = "devices/accounts"
	if queued, queueErr := repo.Enqueue(context.Background(), sameTenant, -10, time.Now()); queueErr != nil || !queued.Created {
		t.Fatal("same-tenant second job", queued, queueErr)
	}
	second, found, err := repo.Claim(context.Background(), time.Minute)
	if err != nil || !found || second.Spec.Tenant == claim.Spec.Tenant {
		t.Fatal("tenant concurrency fence", second, found, err)
	}
	if err = repo.Complete(context.Background(), claim, backgroundwork.Complete("automatic/relation"), backgroundwork.Usage{MetadataReads: 1}); err != nil {
		t.Fatal(err)
	}
	if err = repo.Complete(context.Background(), claim, backgroundwork.Complete("automatic/relation"), backgroundwork.Usage{}); !errors.Is(err, backgroundwork.ErrStaleClaim) {
		t.Fatal("stale completion accepted", err)
	}
	if err = repo.Retry(context.Background(), second, time.Millisecond, backgroundwork.Usage{}, "transient"); err != nil {
		t.Fatal(err)
	}
	retried, found, err := repo.Claim(context.Background(), time.Minute)
	if err == nil && found && retried.JobID != second.JobID {
		if err = repo.Complete(context.Background(), retried, backgroundwork.Complete("independent"), backgroundwork.Usage{}); err != nil {
			t.Fatal(err)
		}
		retried, found, err = repo.Claim(context.Background(), time.Minute)
	}
	if err != nil || !found || retried.JobID != second.JobID || retried.Retries != 1 || retried.Attempt != 2 {
		t.Fatal(retried, found, err)
	}
	if err = repo.Release(context.Background(), retried, backgroundwork.Release{Reason: "foreground pressure"}); err != nil {
		t.Fatal(err)
	}
}
