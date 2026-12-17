package readcapacity

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
)

// Grow relevant rows in all three collections, not payload padding or duplicate
// copies with colliding IDs. Only the first shard has label bucket0. The broad
// aggregate grows; the selective raw-record answer remains fixed.
func growthFixture(multiplier int) corpus {
	d := fixture()
	for shard := 1; shard < multiplier; shard++ {
		for i := 0; i < 256; i++ {
			key := fmt.Sprintf("s%02di%03d", shard, i)
			u := shard*32 + i%32
			d["items"][key] = fmt.Sprintf(`{ "label":"growth%d", "cost":%d, "links":[{"principal":"u%d","realm":"r%d","enabled":true},{"principal":"u%d","realm":"wrong","enabled":true},{"principal":"u%d","realm":"r%d","enabled":true}] }`, shard, i+1, u, i%2, u, u, i%2)
		}
		for i := 0; i < 32; i++ {
			d["owners"][fmt.Sprintf("s%02do%02d", shard, i)] = fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"g%d"}`, shard*32+i, i%2, shard*8+i%8)
		}
		for i := 0; i < 8; i++ {
			d["groups"][fmt.Sprintf("s%02dg%d", shard, i)] = fmt.Sprintf(`{"code":"g%d","active":%t}`, shard*8+i, i%2 == 0)
		}
	}
	return d
}

func selectedRecords(raw map[string]string) map[string]string {
	out := map[string]string{}
	for id, record := range raw {
		var v struct{ Label string }
		if err := json.Unmarshal([]byte(record), &v); err != nil {
			panic(err)
		}
		if v.Label == "bucket0" {
			out[id] = record
		}
	}
	return out
}

func accountingNames(readers int) []string {
	names := []string{"capacity-writer", "capacity-reader1", "json-storage-count-stream-test-control-1", "json-storage-count-stream-test-objects-1", "json-storage-count-stream-test-catalog-1", "json-storage-count-stream-test-trino-1", "json-storage-count-stream-test-trino-worker-1", "json-storage-count-stream-test-trino-worker-2"}
	if readers == 2 {
		names = append(names, "capacity-reader2")
	}
	return names
}

func TestGrowthOracle(t *testing.T) {
	for _, n := range []int{1, 16} {
		d := growthFixture(n)
		raw, sum := expected(d)
		if len(d["items"]) != 256*n || len(d["owners"]) != 32*n || len(d["groups"]) != 8*n || len(raw) != 128*n || sum != int64(16384*n) || len(selectedRecords(raw)) != 64 {
			t.Fatalf("bad independent fixture/oracle multiplier=%d count=%d sum=%d", n, len(raw), sum)
		}
	}
}

func TestReaderCorpusGrowth(t *testing.T) {
	if os.Getenv("READ_CAPACITY_GROWTH") != "1" {
		t.Skip("requires explicit local growth deployment")
	}
	n, err := strconv.Atoi(os.Getenv("READ_CAPACITY_MULTIPLIER"))
	if err != nil || (n != 1 && n != 16) {
		t.Fatal("frozen growth multipliers are 1 and 16")
	}
	path := os.Getenv("READ_CAPACITY_REPORT")
	if path == "" {
		t.Fatal("report required before executing")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("report must be new; never overwrite evidence")
	}
	r := runConfiguredArm(t, 2, n)
	wire, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(wire, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("multiplier=%d records=%d qps=%.3f p95_ms=%d exact_fraction=%.3f pass=%t setup_error=%s", n, r.SeedRecords, r.ExactQPS, r.P95MS, r.SuccessFraction, r.Pass, r.SetupError)
	if !r.Pass {
		t.Error("frozen growth arm failed; preserve evidence")
	}
}
