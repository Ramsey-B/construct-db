package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Planning-only, bounded diagnostic on the failed fixture. No admission Init,
// maintenance step/retry, writes or draining of the 57 pending receipts.
func TestLakeDeleteSelection(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_DELETE_INSPECT") != "1" {
		t.Skip("explicit retained selection diagnostic")
	}
	const warehouse = "preflight_1791647511880522392"
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	db := queueControl(t)
	s, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(db, s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "scoped-tenant", CollectionID: "generic-records"}
	j, e := a.Maintenance(ctx, c)
	if e != nil || j.Complete || j.Generation != 7 || j.Base.Snapshot != 2359041778764893304 {
		t.Fatal(j, e)
	}
	reader := lakeQueryReader(t, a, warehouse)
	cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	before := cut.Snapshots()[0]
	if before.SnapshotID != j.Base.Snapshot {
		t.Fatal("head changed")
	}
	snap := strconv.FormatInt(j.Base.Snapshot, 10)
	encoded, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	digest := sha256.Sum256(encoded)
	b, e := compactCommand(ctx, warehouse, fmt.Sprintf("c_%x", digest[:28]), j.Operation, "http://catalog:8181/catalog", "-expected-uuid", j.Base.TableUUID, "-expected-snapshot", snap, "-snapshot", snap, "-partition-spec", "0", "-bucket", "0", "-data-files", "2", "-scoped-commit", "-inspect-selection").CombinedOutput()
	if e != nil {
		t.Fatalf("inspect: %v %s", e, b)
	}
	var result struct {
		Before, After int64
		TotalIO       struct{ WriteBytes int64 }
		Selection     struct {
			Candidates []struct {
				CandidateDeletes, UnionDeletes int
				UnionBytes                     int64
				Fits                           bool
			}
			DeleteLimit int
			InputLimit  int64
		}
	}
	if json.Unmarshal(b, &result) != nil || result.Before != j.Base.Snapshot || result.After != 0 || result.TotalIO.WriteBytes != 0 || len(result.Selection.Candidates) != 2 {
		t.Fatal("invalid diagnostic", string(b))
	}
	for _, candidate := range result.Selection.Candidates {
		if candidate.UnionDeletes <= result.Selection.DeleteLimit || candidate.UnionBytes > result.Selection.InputLimit || candidate.Fits {
			t.Fatal("unexpected refusal boundary", candidate)
		}
	}
	after, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil || after.Snapshots()[0].SnapshotID != before.SnapshotID {
		t.Fatal("inspection changed head")
	}
	var pending int
	if e = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1 AND NOT complete`, warehouse).Scan(&pending); e != nil || pending != 57 {
		t.Fatal("pending queue changed", pending, e)
	}
	t.Logf("DELETE_SELECTION %s", strings.TrimSpace(string(b)))
}
