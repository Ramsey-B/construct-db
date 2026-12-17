package lakecontract

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func TestLakeProjectionConflictAndRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	warehouse, _, s, a, c := queueFixture(t)
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/transactions/commit") {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return false
			}
		}
		return true
	}, nil)
	key := jsonprofile.RecordKey{Collection: c, RecordID: "same"}
	type outcome struct {
		mutation lakerecords.Mutation
		err      error
	}
	results := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		writer, err := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
		if err != nil {
			t.Fatal(err)
		}
		writer, err = writer.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		m := lakerecords.Mutation{Key: key, OperationID: fmt.Sprintf("writer-%d", i), Raw: []byte(fmt.Sprintf(`{"field%d":"value"}`, i))}
		go func() { _, err := writer.Apply(ctx, m); results <- outcome{m, err} }()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-arrived:
		case <-ctx.Done():
			t.Fatal("both schema/data commits did not stage")
		}
	}
	// Provisioned empty snapshot remains readable while both incompatible
	// alias registrations and their data writes are waiting to publish.
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{"extra": {Path: []string{"extra"}, Type: "integer"}}}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}
	limits := lakerecords.QueryLimits{Rows: 10, Bytes: 4096}
	if got, e := reader.Execute(ctx, cut, cat, plan, limits); e != nil || !got.Complete || got.Count != 0 {
		t.Fatalf("staged schema visible: %+v %v", got, e)
	}
	close(release)
	successes := 0
	var winner lakerecords.Mutation
	for i := 0; i < 2; i++ {
		select {
		case out := <-results:
			if out.err == nil {
				successes++
				winner = out.mutation
			}
		case <-ctx.Done():
			t.Fatal("schema race did not finish")
		}
	}
	if successes != 1 {
		t.Fatalf("schema race successes=%d", successes)
	}
	head, err := s.Get(ctx, key)
	if err != nil || string(head.Raw) != string(winner.Raw) || head.Revision != 1 {
		t.Fatalf("schema/data winner mismatch: %+v %v", head, err)
	}
	before := batchState(t, warehouse)
	droppedEndpoint, dropped := dropCatalogCommitResponse(t)
	writer, err := lakerecords.New(recordOpenerAt(warehouse, droppedEndpoint), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	writer, err = writer.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	change := lakerecords.Mutation{Key: key, OperationID: "lost-schema-response", ExpectedRevision: 1, Raw: []byte(`{"extra":7}`)}
	if got, e := writer.Apply(ctx, change); e != nil || got.Revision != 2 || dropped.Load() != 1 {
		t.Fatalf("schema/data lost response: %+v %v dropped=%d", got, e, dropped.Load())
	}
	after := batchState(t, warehouse)
	if after.snapshots != before.snapshots+1 {
		t.Fatal("response loss repeated schema/data publication")
	}
	if got, e := writer.Apply(ctx, change); e != nil || !got.Replayed || batchState(t, warehouse).snapshot != after.snapshot {
		t.Fatalf("schema retry republished: %+v %v", got, e)
	}
	fresh, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "extra", `7`)}
	if got, e := reader.Execute(ctx, fresh, cat, plan, limits); e != nil || !got.Complete || got.Count != 1 || got.Strategy != "pinned_typed_scalar" {
		t.Fatalf("reconciled typed query: %+v %v", got, e)
	}
	t.Logf("incompatible concurrent field registration has one whole winner; dropped schema/data commit response reconciles with no extra snapshot; warehouse=%s", warehouse)
}
