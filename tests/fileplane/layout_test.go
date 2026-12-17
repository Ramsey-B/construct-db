package fileplane

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

type layoutSource struct {
	Status    string `json:"status"`
	FilePlane struct {
		Status, Namespace, Profile string
		Requests                   int
		Final                      bool `json:"final_full_raw_and_array_oracles"`
		Admissions                 []soakAdmission
		Summary                    struct {
			All bool `json:"all_offered_work_published"`
		}
	} `json:"fileplane"`
}

func decodeLayoutSource(b []byte) (layoutSource, error) {
	var s layoutSource
	if err := json.Unmarshal(b, &s); err != nil {
		return s, err
	}
	f := s.FilePlane
	if s.Status != "capabilities_passed" || f.Status != "passed" || f.Profile != "15m" || f.Requests != 226 || !f.Final || !f.Summary.All || !namespacePattern.MatchString(f.Namespace) || len(f.Admissions) != 226 {
		return s, errors.New("requires a complete passing 226-request soak report")
	}
	for i, a := range f.Admissions {
		if a.Index != i || !a.Accepted {
			return s, errors.New("invalid source admissions")
		}
	}
	return s, nil
}

type layoutHead struct {
	Op, RawLocation, ItemsLocation string
	Raw, Items                     int64
}

func readLayoutHead(ctx context.Context, p *Plane, ns string) (h layoutHead, err error) {
	err = p.DB.QueryRowContext(ctx, `SELECT published_op,raw_snapshot,items_snapshot,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 AND active_op IS NULL`, ns).Scan(&h.Op, &h.Raw, &h.Items, &h.RawLocation, &h.ItemsLocation)
	return
}

// Offline baseline only: separate unregistered tables, no deletes or publication
// protocol. It cannot replace the online writer or serve concurrent updates.
func layoutBulk(ctx context.Context, p *Plane, ns string, state map[key]Mutation) (soakView, error) {
	var v soakView
	if err := p.Catalog.CreateNamespace(ctx, table.Identifier{ns}, nil); err != nil {
		return v, err
	}
	keys := make([]key, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Tenant == keys[j].Tenant {
			return keys[i].ID < keys[j].ID
		}
		return keys[i].Tenant < keys[j].Tenant
	})
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.CreateTable(ctx, table.Identifier{ns, stage}, schema(stage), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": "8388608"}))
		if err != nil {
			return v, err
		}
		// At most 1,024 parents / 32,768 elements per Arrow batch for this
		// fixture (maximum fanout 32); Plan.rows also enforces byte bounds.
		for offset := 0; offset < len(keys); offset += 1024 {
			var mutations []Mutation
			for _, k := range keys[offset:min(offset+1024, len(keys))] {
				mutations = append(mutations, state[k])
			}
			_, raw, items, err := (Plan{Mutations: mutations}).rows()
			if err != nil {
				return v, err
			}
			rows := raw
			if stage == "items" {
				rows = items
			}
			if len(rows) == 0 {
				continue
			}
			r, err := record(schema(stage), rows)
			if err != nil {
				return v, err
			}
			tx := tbl.NewTransaction()
			err = tx.Append(ctx, r, nil)
			r.Release()
			if err != nil {
				return v, err
			}
			tbl, err = tx.Commit(ctx)
			if err != nil {
				return v, err
			}
		}
		if stage == "raw" {
			v.Raw = tbl.CurrentSnapshot().SnapshotID
		} else {
			v.Items = tbl.CurrentSnapshot().SnapshotID
		}
	}
	return v, nil
}

type layoutRead struct {
	Layout string       `json:"layout"`
	Round  int          `json:"round"`
	Warmup bool         `json:"warmup"`
	Worker int          `json:"worker"`
	Result trino.Result `json:"result"`
}

func TestComposeFilePlaneLayout(t *testing.T) {
	path := os.Getenv("FILEPLANE_LAYOUT_SOURCE")
	if path == "" {
		t.Skip("explicit layout source report required")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("requires isolated Compose")
	}
	report := map[string]any{"profile": "layout", "scale_qualified": false, "online_compaction": false, "readers": 2, "ingestion_during_measurement": false, "warmup_rounds": 2, "measured_rounds": 10}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 23*time.Minute)
	defer cancel()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	source, err := decodeLayoutSource(b)
	if err != nil {
		t.Fatal(err)
	}
	report["source_report_sha256"] = fmt.Sprintf("%x", sha256.Sum256(b))
	ns := source.FilePlane.Namespace
	report["source_namespace"] = ns
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	c, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: c}
	head, err := readLayoutHead(ctx, p, ns)
	l.must(err)
	if head.Op != "batch-225" {
		t.Fatal("source is not the completed soak head")
	}
	report["source_head"] = head
	state := map[key]Mutation{}
	oracle := &soakOracle{}
	l.must(oracle.apply(state, soakSeed()))
	for i := 0; i < 226; i++ {
		l.must(oracle.apply(state, soakMutations(i)))
	}
	// Never accept matching aggregates alone as proof of equal datasets.
	t.Log("LAYOUT_PROGRESS validating every retained source record and array")
	l.must(soakFinalOracle(ctx, p, c, ns, state))
	report["source_full_oracle"] = true
	fresh := fmt.Sprintf("fl_%d", time.Now().UnixNano())
	report["namespace"] = fresh
	t.Log("LAYOUT_PROGRESS building bounded append-only baseline")
	v, err := layoutBulk(ctx, p, fresh, state)
	l.must(err)
	old := soakView{Raw: head.Raw, Items: head.Items, Want: oracle.rows()}
	v.Want = oracle.rows()
	report["baseline_snapshots"] = v
	for _, stage := range []string{"raw", "items"} {
		a, b := old.Raw, v.Raw
		if stage == "items" {
			a, b = old.Items, v.Items
		}
		left := fmt.Sprintf("SELECT * FROM lake.%s.%s FOR VERSION AS OF %d", ns, stage, a)
		right := fmt.Sprintf("SELECT * FROM lake.%s.%s FOR VERSION AS OF %d", fresh, stage, b)
		_, err = soakCheck(ctx, c, "SELECT count(*) FROM (("+left+" EXCEPT ALL "+right+") UNION ALL ("+right+" EXCEPT ALL "+left+"))", [][]any{{0}})
		l.must(err)
	}
	report["full_bidirectional_raw_and_array_equality"] = true
	for _, arm := range []struct{ name, ns string }{{"accumulated", ns}, {"bulk", fresh}} {
		metrics, err := soakFileMetrics(ctx, p, c, arm.ns)
		l.must(err)
		report[arm.name+"_files"] = metrics
	}
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory_before_reads"] = mem
	var observations []layoutRead
	defer func() { report["reads"] = observations }()
	for round := 0; round < 12; round++ {
		order := []string{"accumulated", "bulk"}
		if round%2 == 1 {
			order[0], order[1] = order[1], order[0]
		}
		for _, arm := range order {
			name, view := ns, old
			if arm == "bulk" {
				name, view = fresh, v
			}
			var wg sync.WaitGroup
			results := make([]layoutRead, 2)
			errs := make([]error, 2)
			start := make(chan struct{})
			for worker := 0; worker < 2; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					<-start
					r, e := soakCheck(ctx, c, soakReadSQL(name, view), view.Want)
					results[worker] = layoutRead{arm, round, round < 2, worker, r}
					errs[worker] = e
				}(worker)
			}
			close(start)
			wg.Wait()
			observations = append(observations, results...)
			for _, e := range errs {
				l.must(e)
			}
		}
		t.Logf("LAYOUT_PROGRESS round=%d complete", round)
	}
	summaries := map[string]any{}
	for _, arm := range []string{"accumulated", "bulk"} {
		var latency, cpu, rows, bytes []int64
		for _, r := range observations {
			if r.Layout == arm && !r.Warmup {
				latency = append(latency, r.Result.ElapsedMS)
				cpu = append(cpu, r.Result.Stats.CPUTimeMillis)
				rows = append(rows, r.Result.Stats.ProcessedRows)
				bytes = append(bytes, r.Result.Stats.ProcessedBytes)
			}
		}
		summaries[arm] = map[string]any{"queries": len(latency), "latency_p50_ms": percentile(latency, 50), "latency_p95_ms": percentile(latency, 95), "cpu_p50_ms": percentile(cpu, 50), "processed_rows_p50": percentile(rows, 50), "processed_bytes_p50": percentile(bytes, 50)}
	}
	report["summary"] = summaries
	after, err := readLayoutHead(ctx, p, ns)
	l.must(err)
	if !reflect.DeepEqual(head, after) {
		t.Fatal("source changed during comparison")
	}
	report["source_head_unchanged"] = true
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
		l.must(err)
		loc := head.RawLocation
		if stage == "items" {
			loc = head.ItemsLocation
		}
		if tbl.MetadataLocation() != loc {
			t.Fatal("source catalog changed")
		}
	}
	mem, err = selfMemory()
	l.must(err)
	report["writer_memory_after"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}

func TestLayoutSourceRequiresCompleteSuccessfulEvidence(t *testing.T) {
	s := layoutSource{Status: "capabilities_passed"}
	s.FilePlane.Status = "passed"
	s.FilePlane.Profile = "15m"
	s.FilePlane.Namespace = "fp_123"
	s.FilePlane.Requests = 226
	s.FilePlane.Final = true
	s.FilePlane.Summary.All = true
	for i := 0; i < 226; i++ {
		s.FilePlane.Admissions = append(s.FilePlane.Admissions, soakAdmission{Index: i, Accepted: true})
	}
	b, _ := json.Marshal(s)
	if _, err := decodeLayoutSource(b); err != nil {
		t.Fatal(err)
	}
	s.FilePlane.Admissions[75].Accepted = false
	b, _ = json.Marshal(s)
	if _, err := decodeLayoutSource(b); err == nil {
		t.Fatal("refused source accepted")
	}
	for _, b := range [][]byte{nil, []byte(`{}`), []byte(`{"status":"failed"}`)} {
		if _, err := decodeLayoutSource(b); err == nil {
			t.Fatal("incomplete evidence accepted")
		}
	}
}
