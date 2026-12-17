package trinoapplication

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Read-only audit of retained fixtures; never resets work, seeds coverage or
// edits schema. Use only on the isolated synthetic application namespace.
func TestApplicationRetainedDerivationDrain(t *testing.T) {
	if os.Getenv("TRINO_APPLICATION_RECOVERY_AUDIT") != "1" {
		t.Skip("explicit retained-fixture audit")
	}
	f := applicationFixture(t)
	deadline := time.Now().Add(120 * time.Second)
	var pending int
	for {
		err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM lake_admission.field_value_work WHERE namespace=$1 AND (requested<>completed OR backfill_required OR coverage_status<>'complete')`, f.namespace).Scan(&pending)
		if err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("retained derivation did not drain: %d pending", pending)
		}
		time.Sleep(250 * time.Millisecond)
	}
	rows, err := f.db.QueryContext(f.ctx, `SELECT c.tenant,c.collection,w.source_snapshot,w.expected_records,w.indexed_records FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND (c.collection LIKE '%replan_%' OR c.collection LIKE '%_concurrent' OR c.collection='raw_20261108a_matrix_assets') ORDER BY c.tenant,c.collection`, f.namespace)
	if err != nil {
		t.Fatal(err)
	}
	type item struct {
		tenant, col, snapshot string
		expected, indexed     int64
	}
	var items []item
	for rows.Next() {
		var v item
		if err = rows.Scan(&v.tenant, &v.col, &v.snapshot, &v.expected, &v.indexed); err != nil {
			t.Fatal(err)
		}
		items = append(items, v)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if len(items) < 13 {
		t.Fatal("retained fixture set missing", len(items))
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	for _, v := range items {
		if _, err = strconv.ParseInt(v.snapshot, 10, 64); err != nil {
			t.Fatal(err)
		}
		wire, _ := json.Marshal([]string{v.tenant, v.col})
		hash := sha256.Sum256(wire)
		table := "c_" + hex.EncodeToString(hash[:28])
		result, err := f.engine.Query(f.ctx, fmt.Sprintf(`SELECT count(*) FROM lake.generic."%s" FOR VERSION AS OF %s WHERE tenant_id=%s AND collection_id=%s AND NOT deleted`, table, v.snapshot, quote(v.tenant), quote(v.col)))
		if err != nil || len(result.Rows) != 1 || len(result.Rows[0]) != 1 {
			t.Fatal("source count", v.col, err)
		}
		var count int64
		if json.Unmarshal(result.Rows[0][0], &count) != nil || count != v.expected || count != v.indexed {
			t.Fatal("retained population differs", v.col, count, v.expected, v.indexed)
		}
	}
	t.Logf("retained_derivation_pending=0 independently_verified_populations=%d", len(items))
}
