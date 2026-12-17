package lakecontract

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func startRelationshipBackfillRunner(t *testing.T, h *acceptanceHTTP, ports *lakerecords.CollectionAPI) func() {
	t.Helper()
	handlers, closeReader, err := ports.BackgroundAutomationHandlers(h.repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 256, OutputBytes: 256 << 10},
		Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	return func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error("relationship runner", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("relationship runner did not stop")
		}
		if err := closeReader(); err != nil {
			t.Error("relationship reader close", err)
		}
	}
}

func waitRelationshipJobsIdle(t *testing.T, h *acceptanceHTTP, minimum int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var total, active, failed int
		err := h.db.QueryRow(`SELECT count(*),
count(*) FILTER (WHERE state IN ('pending','retry','checkpoint','leased')),
count(*) FILTER (WHERE state='failed')
	FROM json_schema.background_jobs WHERE namespace=$1 AND tenant='acceptance-primary'
	AND kind LIKE 'relationship_%'`, h.warehouse).Scan(&total, &active, &failed)
		if err != nil {
			t.Fatal(err)
		}
		if failed > 0 {
			t.Fatal("relationship backfill job failed", failed)
		}
		if total >= minimum && active == 0 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("relationship jobs did not become idle")
}

func TestLakeRelationshipPolicyBackfillsExistingCatalog(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, admission, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission}
	h.open()
	defer h.close()

	for side, field := range []string{"owner", "principal"} {
		collection := []string{"devices", "users"}[side]
		var after []collectionapi.After
		for i := 0; i < 8; i++ {
			value := fmt.Sprintf("c11a2c5e-45ad-4b1b-8429-6f63e43adb%02d", i)
			mutation := h.write("primary", collection, fmt.Sprint(i), fmt.Sprintf(`{"%s":%q}`, field, value), false)
			after = append(after, collectionapi.After{RecordID: mutation.id, OperationID: mutation.op})
		}
		h.ready("primary", collection, after)
	}

	// Drain the original catalog's seed jobs before introducing the new policy.
	// This proves the rollout does not depend on another write/schema refresh.
	stop := startRelationshipBackfillRunner(t, h, h.ports)
	waitRelationshipJobsIdle(t, h, 2, 30*time.Second)
	stop()

	policy := schemacatalog.DefaultInferredPolicy()
	upgraded, err := h.ports.WithInferredRelationships(&policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = upgraded.ScheduleRelationshipPolicyBackfill(context.Background(), "acceptance-primary"); err != nil {
		t.Fatal(err)
	}
	stop = startRelationshipBackfillRunner(t, h, upgraded)
	defer stop()

	deadline := time.Now().Add(45 * time.Second)
	var found schemacatalog.AutomaticRelationshipRecord
	for time.Now().Before(deadline) {
		page, listErr := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", "devices", "", 32)
		if listErr != nil {
			t.Fatal(listErr)
		}
		for _, relation := range page.Relations {
			if relation.State == schemacatalog.AutomaticInferredState && relation.Evidence.Inference != nil && relation.Evidence.Inference.PolicyDigest == policy.Digest() {
				found = relation
			}
		}
		if found.ID != "" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if found.ID == "" || found.Evidence.Exact.MatchedDistinctKeys != 8 {
		t.Fatal("unchanged catalog was not revalidated under the default policy", found)
	}
	var completed int
	if err = db.QueryRow(`SELECT count(*) FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant='acceptance-primary' AND kind='relationship_policy_backfill'
AND state='completed'`, warehouse).Scan(&completed); err != nil || completed != 1 {
		t.Fatal("durable policy backfill did not complete", completed, err)
	}
}
