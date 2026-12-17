package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

func TestLakeQuerySnapshotRetentionBounds(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated opt-in fixture")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	f.seed("small", map[string]string{"a": `{"value":1}`})
	q := f.query("small", []string{"small"}, nil)
	q.Plan.Mode = "count"
	b := h.expect("primary", "small", "POST", "/queries/snapshots/start", q, "", 200)
	var out collectionapi.Result
	if json.Unmarshal(b, &out) != nil || out.Snapshot == nil || out.Count != 1 {
		t.Fatal(string(b))
	}
	id := strings.Split(out.Snapshot.Token, ".")[1]
	ctx := context.Background()
	// Simulate elapsed store time, not a changed product TTL or wall-clock sleep.
	_, err := db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND token=(SELECT convert_from(state,'UTF8')::jsonb->>'Pin' FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2)`, warehouse, id)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `UPDATE lake_admission.record_cursors SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND id=$2`, warehouse, id)
	if err != nil {
		t.Fatal(err)
	}
	h.expect("primary", "small", "POST", "/queries/snapshots/execute", map[string]any{"token": out.Snapshot.Token, "query": q}, "", 410)
	h.close()
	h.open()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var n int
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2`, warehouse, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("automatic snapshot cleanup did not reclaim state")
		}
		time.Sleep(10 * time.Millisecond)
	}
	fields := map[string]int{}
	for i := 0; i < 65; i++ {
		fields[fmt.Sprintf("field%02d", i)] = i
	}
	raw, _ := json.Marshal(fields)
	f.seed("wide", map[string]string{"a": string(raw)})
	q = f.query("wide", []string{"wide"}, nil)
	q.Plan.Mode = "count"
	// Wide objects are valid for ordinary AND retained queries. Session metadata
	// references a shared generation instead of embedding all fields.
	treeAnswer(t, h, q, 1, "")
	b = h.expect("primary", "wide", "POST", "/queries/snapshots/start", q, "", 200)
	if json.Unmarshal(b, &out) != nil || out.Snapshot == nil {
		t.Fatal(string(b))
	}
	var n int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1`, warehouse).Scan(&n); err != nil || n != 1 {
		t.Fatal("wide retention state", n, err)
	}
	h.expect("primary", "wide", "POST", "/queries/snapshots/close", map[string]string{"token": out.Snapshot.Token}, "", 204)
	t.Log("fixed store expiry, restart-triggered cleanup and 65-field retention pass")
}
