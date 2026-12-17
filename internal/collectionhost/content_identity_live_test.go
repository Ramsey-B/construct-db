package collectionhost

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/lakerecords"
)

// Real HTTP writes through another tenant sharing the same physical posting and
// occurrence shard. No control writes or injected coverage. Compare complete
// immutable membership/value-count/field-count rows, not just queue counters.
func checkUnrelatedContentHTTP(t *testing.T, ctx context.Context, c Config, control *sql.DB) {
	t.Helper()
	db, a, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	var m lakerecords.PublishedMembershipProjection
	var counts lakerecords.PublishedCountSummaryProjection
	for {
		m, err = a.MembershipProjection(ctx, c.Tenant)
		counts, countErr := a.CountSummaryProjection(ctx, c.Tenant)
		var pending bool
		e := control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed) OR EXISTS(SELECT 1 FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed)`, c.Warehouse, c.Tenant).Scan(&pending)
		if e != nil {
			t.Fatal(e)
		}
		if err == nil && countErr == nil && !pending {
			_ = counts
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("content metadata readiness", err, countErr, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	counts, err = a.CountSummaryProjection(ctx, c.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	scan := func(table string, s fieldvalue.SourceCut) []string {
		t.Helper()
		snapshot, e := load(ctx, table)
		if e != nil {
			t.Fatal(e)
		}
		conn, e := c.opener()(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer conn.Close()
		// The capture/use callers below hold the exact output snapshots for this read.
		rows, e := conn.QueryContext(ctx, `SELECT to_json(t)::VARCHAR FROM iceberg_scan(?,snapshot_from_id:=?::BIGINT) t ORDER BY 1`, snapshot.MetadataLocation, s.Snapshot)
		if e != nil {
			t.Fatal(e)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v string
			if e = rows.Scan(&v); e != nil {
				t.Fatal(e)
			}
			out = append(out, v)
		}
		if e = rows.Err(); e != nil {
			t.Fatal(e)
		}
		return out
	}
	snapshotRows := func() [][]string {
		mc, e := a.CaptureMembershipProjectionCut(ctx, c.Tenant, load)
		if e != nil {
			t.Fatal(e)
		}
		defer a.ReleaseMembershipProjectionCut(context.Background(), mc)
		cc, e := a.CaptureCountSummaryProjectionCut(ctx, c.Tenant, load)
		if e != nil {
			t.Fatal(e)
		}
		defer a.ReleaseCountSummaryProjectionCut(context.Background(), cc)
		var out [][]string
		if e = a.UseMembershipProjectionCut(ctx, mc, func(context.Context, lakerecords.TableSnapshot) error {
			out = append(out, scan(m.Table, m.Projection.Projection))
			return nil
		}); e != nil {
			t.Fatal(e)
		}
		if e = a.UseCountSummaryProjectionCut(ctx, cc, func(context.Context, lakerecords.TableSnapshot, lakerecords.TableSnapshot) error {
			out = append(out, scan(counts.ValuesTable, counts.Projection.Values), scan(counts.FieldsTable, counts.Projection.Fields))
			return nil
		}); e != nil {
			t.Fatal(e)
		}
		return out
	}
	before := snapshotRows()
	sources, err := a.MembershipProjectionSources(ctx, c.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	route, err := lakerecords.NewShardedFieldValueLake(c.opener(), "lake", "fieldvalue", c.FieldValueTable, c.FieldValueBuckets, c.FieldValueShards)
	if err != nil {
		t.Fatal(err)
	}
	target := sources[0]
	targetTable, err := route.SnapshotTable(target.Coverage.Scope)
	if err != nil {
		t.Fatal(err)
	}
	other := c
	other.DisableBackgroundWorkers = true
	other.Tenant = c.Tenant + "_unrelated"
	other.MembershipProjectionTempDir = t.TempDir()
	collection := ""
	for i := 0; i < 10000; i++ {
		candidate := fmt.Sprintf("unrelated_%d", i)
		table, e := route.SnapshotTable(fieldvalue.Scope{Tenant: other.Tenant, Namespace: c.Warehouse, Collection: candidate})
		if e != nil {
			t.Fatal(e)
		}
		if table == targetTable {
			collection = candidate
			break
		}
	}
	if collection == "" {
		t.Fatal("no shard collision found")
	}
	handler, _, _, closePorts, err := other.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closePorts()
	server := httptest.NewServer(handler)
	defer server.Close()
	send := func(method, path, body, op string) []byte {
		t.Helper()
		r, e := http.NewRequestWithContext(ctx, method, server.URL+"/v2/collections/"+collection+path, strings.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		r.Header.Set("Authorization", "Bearer "+testToken)
		r.Header.Set("Content-Type", "application/json")
		if op != "" {
			r.Header.Set("Idempotency-Key", op)
		}
		res, e := http.DefaultClient.Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		wire, e := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if e != nil || res.StatusCode < 200 || res.StatusCode >= 300 {
			t.Fatal(res.StatusCode, string(wire), e)
		}
		return wire
	}
	var op struct {
		ID string `json:"operation_id"`
	}
	if json.Unmarshal(send("POST", "/records/new/operations", "", ""), &op) != nil || op.ID == "" {
		t.Fatal("operation missing")
	}
	send("PUT", "/records/new", `{"owner":"totally-unrelated","labels":["alpha","beta"]}`, op.ID)
	for {
		var ready bool
		err = control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection=$3 AND w.coverage_status='complete' AND w.requested=w.completed)`, c.Warehouse, other.Tenant, collection).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("unrelated write publication", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	current, err := a.MembershipProjectionSources(ctx, c.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	changed := false
	for _, s := range current {
		if s.Coverage.Collection == target.Coverage.Collection {
			changed = s.Postings.Snapshot != target.Postings.Snapshot
			if s.ContentRevision != target.ContentRevision {
				t.Fatal("unrelated write changed content revision")
			}
		}
	}
	if !changed {
		t.Fatal("fixture did not advance shared physical snapshot")
	}
	afterM, err := a.MembershipProjection(ctx, c.Tenant)
	if err != nil || afterM.Projection.Generation != m.Projection.Generation {
		t.Fatal("unchanged membership was invalidated/rebuilt", err)
	}
	afterC, err := a.CountSummaryProjection(ctx, c.Tenant)
	if err != nil || afterC.Projection.Generation != counts.Projection.Generation {
		t.Fatal("unchanged count was invalidated/rebuilt", err)
	}
	if after := snapshotRows(); !reflect.DeepEqual(before, after) {
		t.Fatal("unrelated write changed exact metadata rows")
	}
	t.Logf("content_identity_http unchanged_memberships=%d value_counts=%d field_counts=%d physical_rebase=true rebuild=false tenant=%s unrelated=%s", len(before[0]), len(before[1]), len(before[2]), c.Tenant, other.Tenant)
}
