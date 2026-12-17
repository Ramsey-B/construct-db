package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestProjectionProofValidation(t *testing.T) {
	good := []ProjectionCoverage{{"a", "left", strings.Repeat("a", 64), 3, 0}, {"a", "right", strings.Repeat("b", 64), 2, 0}}
	b, _ := json.Marshal(good)
	if e := verifyProjectionProof(b, good); e != nil {
		t.Fatal(e)
	}
	large := append([]ProjectionCoverage(nil), good...)
	large[0].Live = 9007199254740993
	b, _ = json.Marshal(large)
	if e := verifyProjectionProof(b, large); e != nil {
		t.Fatal("int64 proof lost precision", e)
	}
	for _, bad := range [][]byte{nil, []byte("null"), []byte("[]"), []byte("{}"), []byte(strings.Repeat(" ", 32769))} {
		if verifyProjectionProof(bad, good) == nil {
			t.Fatal("invalid proof accepted")
		}
	}
	for _, change := range []func(*ProjectionCoverage){func(c *ProjectionCoverage) { c.Incomplete = 1 }, func(c *ProjectionCoverage) { c.Live = -1 }, func(c *ProjectionCoverage) { c.Tenant = "b" }, func(c *ProjectionCoverage) { c.Fingerprint = "wrong" }, func(c *ProjectionCoverage) { c.Collection = "different" }, func(c *ProjectionCoverage) { c.Live++ }} {
		bad := append([]ProjectionCoverage(nil), good...)
		change(&bad[0])
		b, _ := json.Marshal(bad)
		if verifyProjectionProof(b, good) == nil {
			t.Fatal("mismatched/incomplete proof accepted", bad)
		}
	}
}

// Qualification-only independent audit: deliberately scans pinned root rows and
// compares them with transactional counters. Never used by normal query execution.
func auditProjectionCoverage(l *live, ns string) {
	var snapshot int64
	l.must(l.p.DB.QueryRowContext(l.ctx, `SELECT items_snapshot FROM qualification.file_domains WHERE namespace=$1`, ns).Scan(&snapshot))
	rows, e := l.p.DB.QueryContext(l.ctx, `SELECT tenant,collection,fingerprint,live,incomplete FROM qualification.file_projection_coverage WHERE namespace=$1 ORDER BY tenant,collection LIMIT 33`, ns)
	l.must(e)
	var proofs []ProjectionCoverage
	for rows.Next() {
		var c ProjectionCoverage
		l.must(rows.Scan(&c.Tenant, &c.Collection, &c.Fingerprint, &c.Live, &c.Incomplete))
		proofs = append(proofs, c)
	}
	e = rows.Err()
	rows.Close()
	l.must(e)
	if len(proofs) > 32 {
		l.t.Fatal("counter state exceeded definition bound")
	}
	for _, c := range proofs {
		out, e := l.q.Query(l.ctx, fmt.Sprintf("SELECT count(*),count_if(NOT complete OR projection<>%s) FROM lake.%s.items FOR VERSION AS OF %d WHERE tenant=%s AND collection=%s AND ordinal=-1", sqlString(c.Fingerprint), ns, snapshot, sqlString(c.Tenant), sqlString(c.Collection)))
		l.must(e)
		var live, bad int64
		if len(out.Rows) != 1 || len(out.Rows[0]) != 2 {
			l.t.Fatal("coverage audit shape")
		}
		l.must(json.Unmarshal(out.Rows[0][0], &live))
		l.must(json.Unmarshal(out.Rows[0][1], &bad))
		if live != c.Live || bad != c.Incomplete {
			l.t.Fatalf("coverage counter disagrees with actual rows: %+v actual=%d/%d", c, live, bad)
		}
	}
}

func testProjectionCoveragePublication(t *testing.T, ctx context.Context, p *Plane, q *trino.Client) {
	l := &live{t: t, ctx: ctx, p: p, q: q}
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	defs := []StringProjection{{jsonprofile.Collection{TenantID: "a", CollectionID: "objects"}, []string{`$["owner"]`, `$["entries"][]["tag"]`}, `$["entries"]`}, {jsonprofile.Collection{TenantID: "a", CollectionID: "owners"}, []string{`$["key"]`}, ""}}
	_, e := p.CreateProjectedCollectionDomain(ctx, ns, []string{"a"}, 0, defs)
	l.must(e)
	l.must(p.EnableLifecycle(ctx, ns))
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{defs[0].Scope, defs[1].Scope}))
	serial := 0
	plan := func(ms ...CollectionMutation) CollectionPlan {
		serial++
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		return CollectionPlan{ns, fmt.Sprintf("coverage-%d", serial), base, ms}
	}
	write := func(ms ...CollectionMutation) *CollectionWriteReceipt {
		cp := plan(ms...)
		r, e := p.WriteCollection(ctx, cp, 1)
		l.must(e)
		if r.PhysicalChanges > 0 {
			_, e = p.CloseLifecycleOperation(ctx, ns, cp.Operation, 1)
			l.must(e)
		}
		auditProjectionCoverage(l, ns)
		return r
	}
	object := func(rev int64, body string) CollectionMutation {
		return CollectionMutation{Tenant: "a", Collection: "objects", ID: "one", Revision: rev, Body: body, Delete: body == ""}
	}
	good := `{"owner":"shared","entries":[{"tag":"target"}]}`
	bad := `{"owner":"shared","entries":[` + strings.TrimSuffix(strings.Repeat(`{"tag":"target"},`, 65), ",") + `]}`
	write(object(1, good), CollectionMutation{Tenant: "a", Collection: "owners", ID: "owner", Revision: 1, Body: `{"key":"shared"}`})
	// An older publisher must not advance authority without the coverage protocol.
	if _, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_collection_authority SET generation=generation+1 WHERE namespace=$1`, ns); e == nil || !strings.Contains(e.Error(), "projection coverage publication generation mismatch") {
		t.Fatal("untracked authority publication admitted", e)
	}
	// Pin directly to isolate coverage from asynchronous catalog readiness.
	relation := CollectionRelation{Left: "objects", Right: "owners"}
	var historical []ProjectionCoverage
	pair, e := p.pinCurrentExtra(ctx, ns, "historical", true, func(tx *sql.Tx) error {
		var e error
		historical, e = pinProjectionCoverage(ctx, tx, ns, "historical", "a", relation)
		return e
	})
	l.must(e)
	// Missing or misbound durable evidence must not silently revert to scans or
	// reach the executor. A nil Trino client makes that boundary observable.
	missing := &PreparedCollectionQuery{namespace: ns, reader: "historical", pair: pair, sql: "must not execute", coverageProof: historical}
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_reader_pins SET projection_coverage=NULL WHERE namespace=$1 AND reader='historical'`, ns)
	l.must(e)
	if _, e = p.ExecuteCollectionQuery(ctx, nil, missing); !errors.Is(e, ErrRelational) {
		t.Fatal("missing proof admitted", e)
	}
	encoded, _ := json.Marshal(historical)
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_reader_pins SET projection_coverage=$2 WHERE namespace=$1 AND reader='historical'`, ns, encoded)
	l.must(e)
	missing.pair.ItemsSnapshot++
	if _, e = p.ExecuteCollectionQuery(ctx, nil, missing); !errors.Is(e, ErrRelational) {
		t.Fatal("wrong snapshot proof admitted", e)
	}
	// Both stage commits succeed, but the atomic publication is intentionally
	// rolled back AFTER counters and logical heads have been updated.
	cp := plan(object(2, bad))
	for _, stage := range []string{"raw", "items"} {
		prepared, e := p.PrepareCollection(ctx, cp, stage, 1)
		l.must(e)
		_, e = prepared.Tx.Commit(ctx)
		prepared.DB.Close()
		l.must(e)
	}
	a, e := p.admitCollection(ctx, cp, 1)
	l.must(e)
	digest, e := cp.digest()
	l.must(e)
	injected := errors.New("qualification publication rollback")
	e = p.publishDigestExtra(ctx, cp.binding(), 1, digest, func(tx *sql.Tx) error {
		_, e := finishCollectionAdmission(ctx, tx, cp, a)
		if e != nil {
			return e
		}
		return injected
	})
	if !errors.Is(e, injected) {
		t.Fatal("wrong rollback failure", e)
	}
	auditProjectionCoverage(l, ns)
	var staged int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_projection_outcomes WHERE namespace=$1`, ns).Scan(&staged))
	if staged != 1 {
		t.Fatal("rollback lost staged evidence")
	}
	l.must(p.PublishCollection(ctx, cp, 1))
	l.must(p.PublishCollection(ctx, cp, 1))
	auditProjectionCoverage(l, ns)
	_, e = p.CloseLifecycleOperation(ctx, ns, cp.Operation, 1)
	l.must(e)
	var saved []byte
	l.must(p.DB.QueryRowContext(ctx, `SELECT projection_coverage FROM qualification.file_reader_pins WHERE namespace=$1 AND reader='historical' AND items_snapshot=$2`, ns, pair.ItemsSnapshot).Scan(&saved))
	l.must(verifyProjectionProof(saved, historical))
	// New incomplete evidence refuses before any Trino call (nil client).
	var incomplete []ProjectionCoverage
	badPair, e := p.pinCurrentExtra(ctx, ns, "incomplete", true, func(tx *sql.Tx) error {
		var e error
		incomplete, e = pinProjectionCoverage(ctx, tx, ns, "incomplete", "a", relation)
		return e
	})
	l.must(e)
	prepared := &PreparedCollectionQuery{namespace: ns, reader: "incomplete", pair: badPair, sql: "must not execute", coverageProof: incomplete}
	if _, e = p.ExecuteCollectionQuery(ctx, nil, prepared); !errors.Is(e, ErrRelational) {
		t.Fatal("incomplete proof admitted", e)
	}
	if r := write(object(3, bad)); r.PhysicalChanges != 0 {
		t.Fatal("identical bad payload rewritten")
	}
	write(object(4, good)) // Replacement clears incomplete, not only deletion.
	if _, e = p.ExecuteCollectionQuery(ctx, nil, prepared); !errors.Is(e, ErrRelational) {
		t.Fatal("historical bad proof used current good counts", e)
	}
	l.must(p.ReleasePin(ctx, ns, "incomplete"))
	l.must(p.ReleasePin(ctx, ns, "historical"))
	write(object(5, bad))
	write(object(6, ""))
	write(object(7, good))
	// Exhaust the operation budget with individually valid records. Completeness
	// must come from emitted rows, not per-record re-evaluation at publication.
	var bulk []CollectionMutation
	body := `{"owner":"` + strings.Repeat("x", 1000) + `","entries":[` + strings.TrimSuffix(strings.Repeat(`{"tag":"target"},`, 64), ",") + `]}`
	for i := 0; i < 70; i++ {
		bulk = append(bulk, CollectionMutation{Tenant: "a", Collection: "objects", ID: fmt.Sprintf("bulk-%03d", i), Revision: 1, Body: body})
	}
	write(bulk...)
	var badCount int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT incomplete FROM qualification.file_projection_coverage WHERE namespace=$1 AND tenant='a' AND collection='objects'`, ns).Scan(&badCount))
	if badCount <= 0 || badCount >= 70 {
		t.Fatal("operation budget fixture did not yield mixed completeness", badCount)
	}
	for i := range bulk {
		bulk[i].Body = ""
		bulk[i].Delete = true
		bulk[i].Revision = 2
	}
	write(bulk...)
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_projection_outcomes WHERE namespace=$1`, ns).Scan(&staged))
	if staged != 0 {
		t.Fatal("terminal staged outcomes accumulated", staged)
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&staged))
	if staged != 0 {
		t.Fatal("historical proof pins accumulated")
	}
}
