package lakecontract

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Read-only diagnosis of a retained uncertain publication. No acknowledgement,
// replacement write or retry can erase the original verification failure.
func TestLakeProjectionPublicationDiagnostic(t *testing.T) {
	warehouse := os.Getenv("LAKE_PROJECTION_DIAGNOSTIC")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse != "preflight_1792293236123952675" {
		t.Skip("explicit retained scalar publication diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db := queueControl(t)
	var id, operation string
	var raw []byte
	var revision int64
	if err := db.QueryRowContext(ctx, `SELECT h.record_id,r.raw,r.lake_operation_id,r.payload_revision FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash) WHERE r.namespace=$1 AND NOT r.complete`, warehouse).Scan(&id, &raw, &operation, &revision); err != nil {
		t.Fatal(err)
	}
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.Head(ctx, jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "queue-records"}, RecordID: id})
	if err != nil || string(head.Raw) != string(raw) || head.Revision != revision || head.OperationID != operation {
		t.Fatal("fresh committed head differs from pending receipt", err)
	}
	t.Logf("fresh committed head exactly matches pending receipt: revision=%d raw_bytes=%d; original verification failure retained, receipt not acknowledged", revision, len(raw))
}

// The typed missing marker predates ancestor-shape validation. Exercise both
// legacy unprojected records and current write-time proofs against a lagging
// contract, including incompatible rows excluded by the user's predicate.
func TestLakeProjectionSchemaFallback(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, store, admission, col := queueFixture(t)
	publishQueue(t, admission, newQueueWrite(t, admission, col, "legacy", `{"p":{"n":9007199254740993}}`))
	store, err := store.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	admission, err = lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	reader := lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	cat := lakerecords.QueryCatalog{Tenant: col.TenantID, Collections: map[string]lakerecords.QueryCollection{col.CollectionID: {
		ValidateTypes: true, Fields: map[string]lakerecords.QueryField{"n": {Path: []string{"p", "n"}, Type: "integer"}},
	}}}
	plan := lakerecords.QueryPlan{Collection: col.CollectionID, Output: "left", Mode: "sum", SumField: "n"}
	limits := lakerecords.QueryLimits{Rows: 10, Bytes: 8192}
	write := func(raw string) {
		t.Helper()
		publishQueue(t, admission, newQueueWrite(t, admission, col, "current", raw))
	}
	check := func(want string, schemaError bool) {
		t.Helper()
		cut, err := reader.Capture(ctx, col.TenantID, []string{col.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, err := reader.Execute(ctx, cut, cat, plan, limits)
		if schemaError {
			if !errors.Is(err, lakerecords.ErrQuerySchemaChanged) || out.Complete {
				t.Fatalf("incompatible row accepted: %+v %v", out, err)
			}
			return
		}
		if err != nil || !out.Complete || out.Sum == nil || *out.Sum != want || out.Strategy != "pinned_typed_scalar" {
			t.Fatalf("mixed legacy/projected answer: %+v %v", out, err)
		}
	}
	write(`{"p":{"n":7}}`)
	check("9007199254741000", false)
	// SUM deliberately rejects selected missing/null operands. Exclude them
	// explicitly; compatibility guards must still inspect those same rows.
	plan.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "n", `9007199254740993`)}
	for _, raw := range []string{`{}`, `{"p":null}`, `{"p":{}}`, `{"p":{"n":null}}`} {
		write(raw)
		check("9007199254740993", false)
	}
	// Every bad current row is outside this predicate. No silent empty/partial
	// sum is allowed, whether it is state 1 (ancestor) or state 3 (leaf).
	for _, raw := range []string{`{"p":5}`, `{"p":[]}`, `[]`, `{"p":{"n":"7"}}`, `{"p":{"n":1.0}}`, `{"p":{"n":1e0}}`, `{"p":{"n":9223372036854775808}}`} {
		write(raw)
		check("", true)
	}
	// A path-local ambiguity produces raw-required evidence, not a trusted value.
	write(`{"p":{"n":1,"n":2}}`)
	cut, err := reader.Capture(ctx, col.TenantID, []string{col.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := reader.Execute(ctx, cut, cat, plan, limits); !errors.Is(err, lakerecords.ErrQueryCoverage) || out.Complete {
		t.Fatalf("ambiguous fallback accepted: %+v %v", out, err)
	}
	t.Logf("legacy rows, exact int64, null/missing ancestors, incompatible ancestors/leaves outside filters, duplicate paths; warehouse=%s", warehouse)
}
