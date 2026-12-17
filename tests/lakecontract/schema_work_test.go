package lakecontract

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func schemaRequestedVersion(t *testing.T, db *sql.DB, namespace string, c jsonprofile.Collection) int64 {
	t.Helper()
	var version int64
	if err := db.QueryRow(`SELECT w.requested FROM lake_admission.schema_work w
JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, namespace, c.TenantID, c.CollectionID).Scan(&version); err != nil {
		t.Fatal("missing schema publication notification", err)
	}
	return version
}

func TestLakeSchemaWorkQueue(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	ctx := context.Background()
	r, err := lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	s, err := lakerecords.NewSchemaSource(r)
	if err != nil {
		t.Fatal(err)
	}
	// Enrollment only: this part tests queue SQL, not bucket publication.
	for i := 0; i < 8; i++ {
		key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "work", CollectionID: fmt.Sprintf("c%d", i)}, RecordID: "x"}
		op, err := a.IssueOperation(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = a.Submit(ctx, []lakerecords.Write{{Key: key, OperationID: op, Raw: []byte(`{"v":1}`)}}); err != nil {
			t.Fatal(err)
		}
	}
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 4 {
			t.Fatal("adoption cursor")
		}
		cursor, err = s.AdoptRefresh(ctx, cursor, 3)
		if err != nil {
			t.Fatal(err)
		}
		if cursor == "" {
			break
		}
	}
	// Competing workers must claim distinct jobs, not duplicate all catalog work.
	work := make(chan schemacatalog.RefreshWork, 8)
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, found, err := s.ClaimRefresh(ctx, false)
			if err != nil || !found {
				errs <- fmt.Errorf("claim: %v found=%v", err, found)
				return
			}
			work <- w
		}()
	}
	wg.Wait()
	close(work)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var first schemacatalog.RefreshWork
	for w := range work {
		if seen[w.Collection.CollectionID] {
			t.Fatal("duplicate lease")
		}
		seen[w.Collection.CollectionID] = true
		if first.Version == 0 {
			first = w
		} else if err = s.FinishRefresh(ctx, w, true, 0); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 8 {
		t.Fatal("lost work", seen)
	}
	wrongTenant := first
	wrongTenant.Collection.TenantID = "other-tenant"
	if err = s.FinishRefresh(ctx, wrongTenant, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("cross-tenant completion accepted", err)
	}
	if _, found, err := s.ClaimRefresh(ctx, false); err != nil || found {
		t.Fatal("claimed held/completed work", found, err)
	}
	// Simulate another committed notification while version 1 is in flight.
	if _, err = db.Exec(`UPDATE lake_admission.schema_work SET requested=requested+1 WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND tenant=$2 AND collection=$3)`, warehouse, first.Collection.TenantID, first.Collection.CollectionID); err != nil {
		t.Fatal(err)
	}
	if err = s.FinishRefresh(ctx, first, true, 0); err != nil {
		t.Fatal(err)
	}
	newer, found, err := s.ClaimRefresh(ctx, false)
	if err != nil || !found || newer.Version != first.Version+1 || newer.Collection != first.Collection {
		t.Fatal("new work lost", newer, found, err)
	}
	if err = s.FinishRefresh(ctx, first, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("old attempt acknowledged", err)
	}
	if err = s.FinishRefresh(ctx, newer, false, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, found, err = s.ClaimRefresh(ctx, false); err != nil || found {
		t.Fatal("retry backoff was ignored", found, err)
	}
	// Advance only this fixture's pending retry timestamp, not its lease/version.
	if _, err = db.Exec(`UPDATE lake_admission.schema_work SET ready_at='-infinity' WHERE namespace=$1 AND requested>completed`, warehouse); err != nil {
		t.Fatal(err)
	}
	again, found, err := s.ClaimRefresh(ctx, false)
	if err != nil || !found || again.Version != newer.Version || again.Attempt <= newer.Attempt {
		t.Fatal("partial work lost", again, err)
	}
	// Crash recovery and late completion: expire only the synthetic test lease.
	if _, err = db.Exec(`UPDATE lake_admission.schema_work SET lease_until='-infinity' WHERE namespace=$1 AND requested>completed`, warehouse); err != nil {
		t.Fatal(err)
	}
	restarted, err := lakerecords.NewSchemaSource(r)
	if err != nil {
		t.Fatal(err)
	}
	reclaimed, found, err := restarted.ClaimRefresh(ctx, false)
	if err != nil || !found || reclaimed.Attempt <= again.Attempt {
		t.Fatal("crash recovery", reclaimed, found, err)
	}
	if err = s.FinishRefresh(ctx, again, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("expired attempt accepted", err)
	}
	if err = restarted.FinishRefresh(ctx, reclaimed, true, 0); err != nil {
		t.Fatal(err)
	}
	// Re-adoption must not requeue unchanged completed collections.
	if _, err = s.AdoptRefresh(ctx, "", 100); err != nil {
		t.Fatal(err)
	}
	if _, found, err = s.ClaimRefresh(ctx, false); err != nil || found {
		t.Fatal("adoption reset completed jobs", found, err)
	}
	// Due reconciliation rechecks a cut even without an ordinary write signal.
	if _, err = db.Exec(`UPDATE lake_admission.schema_work SET audit_at='-infinity' WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	audit, found, err := s.ClaimRefresh(ctx, true)
	if err != nil || !found || audit.Version < 2 {
		t.Fatal("audit missing", audit, found, err)
	}
	if err = s.FinishRefresh(ctx, audit, true, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	t.Log("bounded adoption, concurrent claims, version-safe completion, partial retry, restart/lease fencing and due audit pass")
}
