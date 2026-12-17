package lakecontract

import (
	"context"
	"encoding/json"
	"math/big"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
)

func TestLayoutLoadOracle(t *testing.T) {
	for _, n := range []int{2048, 8192, 16384, 32768} {
		old := volumeWant(n, "sum")
		current := volumeWant(n+12, "sum")
		if old.Count != int64(n/4) || current.Count != old.Count+4 {
			t.Fatal("incorrect expected matching inserts")
		}
		before, ok := new(big.Int).SetString(*old.Sum, 10)
		if !ok {
			t.Fatal("invalid sum")
		}
		after, ok := new(big.Int).SetString(*current.Sum, 10)
		if !ok || new(big.Int).Sub(after, before).Cmp(big.NewInt(int64(4*n+22))) != 0 {
			t.Fatal("incorrect expected sum delta")
		}
		if gradeColdVolume(n+12, "sum", coldArrayRaw, old) == nil {
			t.Fatal("stale current answer accepted")
		}
		wrong := "0"
		current.Sum = &wrong
		if gradeColdVolume(n+12, "sum", coldArrayRaw, current) == nil {
			t.Fatal("wrong sum accepted")
		}
	}
	// The second resource arm starts twelve rows later: its next twelve rows
	// add two matches, not four. Keep current and retained-snapshot oracles apart.
	old, current := volumeWant(16396, "sum"), volumeWant(16408, "sum")
	if old.Count != 4100 || current.Count != 4102 {
		t.Fatal("incorrect second-arm counts", old.Count, current.Count)
	}
	before, _ := new(big.Int).SetString(*old.Sum, 10)
	after, _ := new(big.Int).SetString(*current.Sum, 10)
	if new(big.Int).Sub(after, before).Cmp(big.NewInt(32803)) != 0 {
		t.Fatal("incorrect second-arm sum delta")
	}
	if gradeColdVolume(16408, "sum", coldArrayRaw, old) == nil {
		t.Fatal("stale second-arm answer accepted")
	}
}

// One frozen ladder, no model calls. Uses the complete inferred-schema/HTTP
// workflow and its returned queries, not a hand-built executor catalog.
func TestLakeLayoutLoad(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LAYOUT_LOAD") != "1" || os.Getenv("LAKE_LAYOUT_TEST_BINARY") == "" {
		t.Skip("explicit finite layout/load protocol")
	}
	for _, n := range []int{2048, 8192} {
		if !t.Run(strconv.Itoa(n), func(t *testing.T) {
			if warehouse := os.Getenv("LAKE_LAYOUT_LOAD_RESUME"); n == 2048 && warehouse != "" {
				resumeLayoutCurrent(t, warehouse)
				return
			}
			runQuestionVolumeOptions(t, false, volumeQualification{
				sizes: []int{n}, raw: coldArrayRaw, layoutLoad: true, shape: "consolidated-array-load",
			})
		}) {
			t.FailNow()
		}
	}
}

// Direct query replay intentionally binds generations. A current-data query
// needs current bindings; do not weaken replay fencing or wait for profiling.
func layoutRebindableConflict(code int, wire []byte) bool {
	var failure struct {
		Error string `json:"error"`
	}
	return code == 409 && json.Unmarshal(wire, &failure) == nil && failure.Error == "conflict"
}

func rebindLayoutQuery(t *testing.T, h *acceptanceHTTP, q collectionapi.Query) collectionapi.Query {
	t.Helper()
	q.Collections = append([]collectionapi.CollectionVersion(nil), q.Collections...)
	for i, c := range q.Collections {
		wire := h.expect("primary", c.Collection, "POST", "/schema", map[string]any{}, "", 200)
		var g collectionapi.Schema
		if json.Unmarshal(wire, &g) != nil || g.Generation <= 0 {
			t.Fatal("missing current schema")
		}
		q.Collections[i].Generation = g.Generation
	}
	return q
}

func TestLayoutRebindableConflict(t *testing.T) {
	for _, v := range []struct {
		code int
		body string
		want bool
	}{
		{409, `{"error":"conflict"}`, true},
		{503, `{"error":"conflict"}`, false},
		{409, `{"error":"unavailable"}`, false},
		{409, `{"error":"invalid_query"}`, false},
		{409, `bad`, false},
		{200, `{"error":"conflict"}`, false},
	} {
		if layoutRebindableConflict(v.code, []byte(v.body)) != v.want {
			t.Fatal(v)
		}
	}
}

func checkLayoutCurrent(t *testing.T, h *acceptanceHTTP, n int, queries []collectionapi.Query) {
	t.Helper()
	for _, q := range queries {
		began := time.Now()
		var b []byte
		for attempt := 0; attempt < 2; attempt++ {
			q = rebindLayoutQuery(t, h, q)
			var code int
			code, b = h.call("primary", "exhibitions", "POST", "/queries/execute", q, "")
			if code == 200 {
				break
			}
			if attempt == 0 && layoutRebindableConflict(code, b) {
				// Direct replay is generation-fenced. Match the documented client
				// rebind on concurrent publication, not a readiness wait. Do not
				// retry timeouts, unavailable data or incompatible field contracts.
				t.Logf("layout_current_rebind mode=%s attempt=1", q.Plan.Mode)
				continue
			}
			t.Fatalf("current query status=%d mode=%s body=%s", code, q.Plan.Mode, b)
		}
		var got collectionapi.Result
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if err := gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got); err != nil {
			t.Fatal("current freshness", err)
		}
		t.Logf("layout_load_current rows=%d mode=%s count=%d exact=true elapsed_ms=%d", n, q.Plan.Mode, got.Count, time.Since(began).Milliseconds())
	}
}

// Resume only the previously unrun current-data checks, preserving the original
// successful load/rewrite observations instead of rerunning the whole first stage.
func resumeLayoutCurrent(t *testing.T, warehouse string) {
	db := queueControl(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	checkLayoutCurrent(t, h, 2060, layoutQueries(t, h))
}

func layoutQueries(t *testing.T, h *acceptanceHTTP) []collectionapi.Query {
	t.Helper()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	cols := []string{"exhibitions", "venues", "sponsors", "artifacts"}
	for _, col := range cols {
		b := h.expect("primary", col, "POST", "/schema", map[string]any{}, "", 200)
		var g collectionapi.Schema
		if json.Unmarshal(b, &g) != nil || g.Generation <= 0 {
			t.Fatal("missing retained schema")
		}
		f.generations[col] = g
		f.fields[col] = map[string]string{}
		for _, field := range h.fields("primary", col, g) {
			f.fields[col][field.Path] = field.ID
		}
	}
	var queries []collectionapi.Query
	for _, mode := range []string{"count", "sum", "records"} {
		q := f.query("exhibitions", cols, []string{"venue", "sponsor", "artifact"})
		q.Plan.Mode = mode
		q.Plan.Predicates = []queryspec.Predicate{f.pred("venues", `$["accessible"]`, "eq", "true"), f.pred("sponsors", `$["active"]`, "eq", "true"), f.pred("artifacts", `$["medium"]`, "eq", `"oil"`), f.pred("exhibitions", `$["checks"][]["kind"]`, "eq", `"approved"`), f.pred("exhibitions", `$["checks"][]["active"]`, "eq", "true")}
		if mode == "sum" {
			q.Plan.SumField = f.fields["exhibitions"][`$["cost"]`]
		}
		if mode == "records" {
			q.Plan.Predicates = append(q.Plan.Predicates, f.pred("exhibitions", `$["recordKey"]`, "eq", `"r000000"`))
		}
		queries = append(queries, q)
	}
	return queries
}

func qualifyVolumeLayout(t *testing.T, ctx context.Context, warehouse string, n int) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Getenv("LAKE_LAYOUT_TEST_BINARY"), "-test.run", "^TestLayoutBucketRewrite$", "-test.v", "-test.count=1", "-test.timeout=100s")
	cmd.Env = append(os.Environ(), "LAKE_LAYOUT_WAREHOUSE="+warehouse,
		"LAKE_LAYOUT_TABLE="+strings.TrimPrefix(ingestTable("exhibitions"), "lake.generic."),
		"LAKE_LAYOUT_ROWS="+strconv.Itoa(n), "LAKE_LAYOUT_VERIFY=", "LAKE_LAYOUT_INSPECT=")
	b, err := cmd.CombinedOutput()
	t.Logf("layout_load_writer rows=%d %s", n, b)
	if err != nil {
		t.Fatal("bounded layout qualification", err)
	}
}
