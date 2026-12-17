package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemapg"
)

// Configuration is test-local. Production resource and query limits stay intact.
type volumeQualification struct {
	sizes           []int
	raw             func(int) string
	cold            bool
	shape           string
	layoutLoad      bool
	nineReadLoad    bool
	replayEndpoints []string
}

// Move (not duplicate) the high-entropy payload inside the array consumed by
// correlated predicates. Membership and amount remain the independent index
// oracle's values; even split-witness negative rows retain their original checks.
func coldArrayRaw(i int) string {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(volumeRaw(i)), &doc); err != nil {
		panic(err)
	}
	var checks []map[string]json.RawMessage
	if err := json.Unmarshal(doc["checks"], &checks); err != nil {
		panic(err)
	}
	checks[0]["payload"] = doc["padding"]
	delete(doc, "padding")
	b, err := json.Marshal(checks)
	if err != nil {
		panic(err)
	}
	doc["checks"] = b
	b, err = json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return " \n" + string(b) + "\n "
}

func gradeColdVolume(n int, mode string, raw func(int) string, got collectionapi.Result) error {
	if mode != "records" {
		return gradeVolume(n, mode, got)
	}
	if !got.Complete || got.Page != nil || got.Count != 1 || got.Sum != nil || len(got.Groups) != 0 || len(got.Records) != 1 || got.Records[0] != (collectionapi.QueryRecord{ID: "r000000", Raw: raw(0)}) {
		return fmt.Errorf("cold original-byte oracle mismatch")
	}
	return nil
}

func TestColdVolumeOracle(t *testing.T) {
	for _, i := range []int{0, 1, 2, 5, 7} {
		var before, after map[string]json.RawMessage
		if json.Unmarshal([]byte(volumeRaw(i)), &before) != nil || json.Unmarshal([]byte(coldArrayRaw(i)), &after) != nil {
			t.Fatal("invalid generated JSON")
		}
		var checks []map[string]json.RawMessage
		if json.Unmarshal(after["checks"], &checks) != nil || string(checks[0]["payload"]) != string(before["padding"]) || after["padding"] != nil {
			t.Fatal("payload not moved inside referenced array")
		}
		delete(checks[0], "payload")
		b, _ := json.Marshal(checks)
		var want, got any
		_ = json.Unmarshal(before["checks"], &want)
		_ = json.Unmarshal(b, &got)
		wb, _ := json.Marshal(want)
		gb, _ := json.Marshal(got)
		if string(wb) != string(gb) {
			t.Fatal("array witness semantics changed")
		}
	}
	for _, raw := range []func(int) string{volumeRaw, coldArrayRaw} {
		want := volumeWant(8192, "records")
		want.Records[0].Raw = raw(0)
		if err := gradeColdVolume(8192, "records", raw, want); err != nil {
			t.Fatal(err)
		}
		want.Records[0].Raw += " "
		if gradeColdVolume(8192, "records", raw, want) == nil {
			t.Fatal("altered raw bytes accepted")
		}
	}
}

func TestLakeColdVolume(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLD_VOLUME") != "1" {
		t.Skip("explicit finite cold volume protocol")
	}
	// A failed stage stops the experiment, rather than silently continuing to
	// cheaper cases or spending more model calls on an executor failure.
	for _, options := range []volumeQualification{
		{sizes: []int{2048, 8192}, raw: volumeRaw, cold: true, shape: "unreferenced-padding"},
		{sizes: []int{512, 2048}, raw: coldArrayRaw, cold: true, shape: "referenced-array"},
	} {
		if !t.Run(options.shape, func(t *testing.T) { runQuestionVolumeOptions(t, false, options) }) {
			t.FailNow()
		}
	}
}

func runColdVolumeQuery(t *testing.T, h *acceptanceHTTP, meter *publicationMeter, q collectionapi.Query, n int, compressed int64, options volumeQualification) {
	t.Helper()
	// Close destroys the reused reader's DuckDB and its remote-file cache. New
	// reader, same durable bucket data, inferred schema and approved relationships.
	h.close()
	h.open()
	// Quiescent I/O measurement: background publication must not inflate the
	// query counter. Concurrent load is covered by the separate volume protocol.
	h.stop()
	h.stop = nil
	repo, err := schemapg.New(h.db, h.warehouse)
	if err != nil {
		t.Fatal(err)
	}
	ports, err := lakerecords.NewCollectionAPI(h.a, h.r, repo)
	if err != nil {
		t.Fatal(err)
	}
	before := meter.snapshot()
	cpu := capacityCPU()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Sample cgroup memory while Execute runs, not just after intermediates have
	// been freed. This includes the whole runner, not only DuckDB allocations.
	done := make(chan struct{})
	peak := make(chan int64, 1)
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		var maximum int64
		for {
			v, _ := strconv.ParseInt(capacityFile("memory.current"), 10, 64)
			maximum = max(maximum, v)
			select {
			case <-done:
				peak <- maximum
				return
			case <-tick.C:
			}
		}
	}()
	out, executeErr := ports.Execute(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}, q)
	close(done)
	elapsed := time.Since(start).Milliseconds()
	memory := <-peak
	io := publicationCost(before, meter.snapshot())
	afterCPU := capacityCPU()
	for k, v := range cpu {
		afterCPU[k] -= v
	}
	oracleErr := gradeColdVolume(n, q.Plan.Mode, options.raw, out)
	report := map[string]any{"shape": options.shape, "rows": n, "mode": q.Plan.Mode, "elapsed_ms": elapsed, "exact": executeErr == nil && oracleErr == nil, "io": io, "compressed_column_bytes": compressed, "parquet_amplification": float64(io.ParquetBytes) / float64(compressed), "memory_peak_sampled": memory, "cpu_stat": afterCPU, "error": fmt.Sprint(executeErr)}
	b, _ := json.Marshal(report)
	t.Logf("cold_volume_query %s", b)
	if executeErr != nil {
		t.Fatal(executeErr)
	}
	if oracleErr != nil {
		t.Fatal(oracleErr)
	}
	if elapsed >= 30000 || io.ParquetBytes < compressed/2 || io.ParquetBytes > compressed*12 || io.Upload != 0 {
		t.Fatalf("cold I/O/deadline gate failed: elapsed=%d cost=%+v compressed=%d", elapsed, io, compressed)
	}
}
