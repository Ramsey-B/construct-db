package readcapacity

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/tests/capacitymetrics"
)

// Only the local test fixture can be addressed. No trace headers, bodies,
// request parameters, object names or credentials are written to evidence.
type pruningHTTP struct {
	Request  struct{ Method, Path string }
	Response struct {
		Status int `json:"statuscode"`
	}
}

type pruningWork struct {
	Files, ParquetFiles, GET, Head, Ranges int
	Bytes                                  uint64
	ReaderCPU, CombinedCPU, LatencyMS      float64
	Cost                                   capacitymetrics.Report
}

func pruningRequest(ctx context.Context, method, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:19000"+path, nil)
	if err != nil {
		return nil, err
	}
	const empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	req.Header.Set("X-Amz-Content-Sha256", empty)
	cred := aws.Credentials{AccessKeyID: os.Getenv("PRUNE_LOCAL_USER"), SecretAccessKey: os.Getenv("PRUNE_LOCAL_PASSWORD")}
	if err = v4.NewSigner().SignHTTP(ctx, cred, req, empty, "s3", "us-east-1", time.Now()); err != nil {
		return nil, err
	}
	return (&http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(req)
}

// Drain a bounded trace through a missing-object HEAD. Both markers run
// outside accounting. A dropped event also fails the server-counter check.
func pruningTrace(t *testing.T, ctx context.Context) func() []pruningHTTP {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	r, err := pruningRequest(ctx, "GET", "/minio/admin/v3/trace?s3=true")
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != 200 {
		r.Body.Close()
		t.Fatal("local trace status", r.StatusCode)
	}
	ch := make(chan pruningHTTP, 4096)
	go func() {
		defer close(ch)
		defer r.Body.Close()
		dec := json.NewDecoder(io.LimitReader(r.Body, 32<<20))
		for {
			var e struct{ HTTP *pruningHTTP }
			if dec.Decode(&e) != nil {
				return
			}
			if e.HTTP != nil {
				select {
				case ch <- *e.HTTP:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return func() []pruningHTTP {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		marker := fmt.Sprintf("/trino-application/qualification-trace-marker-%d", time.Now().UnixNano())
		m, err := pruningRequest(wait, "HEAD", marker)
		if err != nil {
			t.Fatal(err)
		}
		m.Body.Close()
		if m.StatusCode != 404 {
			t.Fatal("marker status", m.StatusCode)
		}
		var out []pruningHTTP
		for len(out) < 4096 {
			select {
			case e, ok := <-ch:
				if !ok {
					t.Fatal("MinIO trace ended before marker")
				}
				if e.Request.Path == marker && e.Request.Method == "HEAD" && e.Response.Status == 404 {
					return out
				}
				out = append(out, e)
			case <-wait.Done():
				t.Fatal("missing MinIO trace marker")
			}
		}
		t.Fatal("trace overflow")
		return nil
	}
}

func (w *pruningWork) reconcile(events []pruningHTTP) error {
	files := map[string]bool{}
	for _, e := range events {
		if !strings.HasPrefix(e.Request.Path, "/trino-application/") {
			return fmt.Errorf("foreign bucket activity")
		}
		switch {
		case e.Request.Method == "HEAD" && e.Response.Status == 200:
			w.Head++
		case e.Request.Method == "GET" && (e.Response.Status == 206 || e.Response.Status == 200):
			w.GET++
			if e.Response.Status == 206 {
				w.Ranges++
			}
		default:
			return fmt.Errorf("unexpected storage event %s %d", e.Request.Method, e.Response.Status)
		}
		files[e.Request.Path] = true
	}
	w.Files = len(files)
	for path := range files {
		if strings.HasSuffix(path, ".parquet") {
			w.ParquetFiles++
		}
	}
	var gets, heads uint64
	for k, v := range w.Cost.BucketCounters {
		switch {
		case strings.HasPrefix(k, "minio_api_requests_traffic_sent_bytes{"):
			w.Bytes += v
		case strings.HasPrefix(k, `minio_api_requests_total{name="GetObject"`):
			gets += v
		case strings.HasPrefix(k, `minio_api_requests_total{name="HeadObject"`):
			heads += v
		case strings.HasPrefix(k, "minio_api_requests_total{") && v != 0:
			return fmt.Errorf("unexpected bucket operation")
		}
	}
	if uint64(w.GET) != gets || uint64(w.Head) != heads {
		return fmt.Errorf("trace GET/HEAD %d/%d, counters %d/%d", w.GET, w.Head, gets, heads)
	}
	return nil
}

type pruningTrial struct {
	Arm, AnswerSHA256 string
	Records           int
	Reads             []pruningWork
}

func TestIsolatedPruning(t *testing.T) {
	arm := os.Getenv("READ_PRUNING_ARM")
	if arm == "" {
		t.Skip("requires run-pruning.sh")
	}
	growth := map[string]int{"two": 1, "growth": 16}[arm]
	if growth == 0 {
		t.Fatal("unknown arm")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	c := client{base: "http://127.0.0.1:19094", ctx: ctx, growth: true}
	d, rels := retainedFixture(t, c, growth)
	held, err := c.prepareCut(d, nil, rels)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := os.ReadFile(filepath.Join(os.Getenv("READ_PRUNING_ROOT"), arm, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	var original externalCapacityReport
	if json.Unmarshal(wire, &original) != nil || !original.Pass || original.API.CorpusMultiplier != growth || len(original.API.Batches) != 4 {
		t.Fatal("wrong retained source report")
	}
	held.Sources = original.API.Batches[3].Sources
	if len(held.Sources) != 3 || len(held.SelectedRaw) != 41 {
		t.Fatal("unexpected fixture")
	}
	answer, _ := json.Marshal(held.SelectedRaw)
	result := pruningTrial{Arm: arm, Records: len(held.SelectedRaw), AnswerSHA256: fmt.Sprintf("%x", sha256.Sum256(answer))}
	q := held.Q
	q.Plan.Mode = "records"
	q.Plan.SumField = ""
	q.Plan.Predicates = append(q.Plan.Predicates, *held.RecordPredicate)
	const path = "collections/items/queries/snapshots/"
	barrier := pruningTrace(t, ctx)
	for i := 0; i < 4; i++ {
		if len(barrier()) != 0 {
			t.Fatal("unexpected bucket activity between queries")
		}
		endpoint := path + "start"
		var body any = q
		if i > 0 {
			endpoint = path + "execute"
			body = map[string]any{"token": held.Token, "query": q}
		}
		var r collectionapi.Result
		o, err := capacitymetrics.StartNamed(ctx, "colima-json-capacity", []string{"pruning-reader", "json-storage-count-stream-test-objects-1", "json-storage-count-stream-test-control-1"})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		err = c.call("POST", endpoint, body, "", &r)
		w := pruningWork{LatencyMS: float64(time.Since(start).Microseconds()) / 1000, Cost: o.Finish()}
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if r.Snapshot == nil || r.Snapshot.Token == "" {
				t.Fatal("missing protected snapshot")
			}
			held.Token = r.Snapshot.Token
			defer func() {
				if err := c.call("POST", path+"close", map[string]string{"token": held.Token}, "", nil); err != nil {
					t.Error(err)
				}
			}()
		}
		if err = check(r, held, "records"); err != nil {
			t.Fatal(err)
		}
		if !w.Cost.Valid || len(w.Cost.Containers) != 3 {
			t.Fatal("invalid resource ledger", w.Cost.Error)
		}
		for name, cost := range w.Cost.Containers {
			if strings.HasPrefix(name, "reader1-") && cost.MemoryLimit == 1<<30 && cost.CPULimit == 1 {
				w.ReaderCPU = cost.CPUSeconds
			}
		}
		w.CombinedCPU = w.Cost.CPUSeconds
		if w.ReaderCPU <= 0 {
			t.Fatal("invalid reader cost or limits")
		}
		if err = w.reconcile(barrier()); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s request=%d files=%d get=%d head=%d ranges=%d sent=%d cpu=%.4f all_cpu=%.4f", arm, i, w.Files, w.GET, w.Head, w.Ranges, w.Bytes, w.ReaderCPU, w.CombinedCPU)
		result.Reads = append(result.Reads, w)
	}
	savePruning(t, os.Getenv("READ_PRUNING_OUTPUT"), result)
}

func savePruning(t *testing.T, path string, v any) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	err = json.NewEncoder(f).Encode(v)
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	if err != nil {
		t.Fatal(err)
	}
}

type pruningComparison struct {
	AnswerSHA256 string
	Verified     int
	Cold, Warm   map[string]map[string]float64
	ColdRatio    map[string]float64
	Pass         bool
}

func (w pruningWork) readerID() string {
	// Compose one-off jobs can omit a container number.
	var r *capacitymetrics.ContainerCost
	for name, cost := range w.Cost.Containers {
		if strings.HasPrefix(name, "reader1-") {
			r = cost
		}
	}
	b, c := w.Cost.Containers["objects-1"], w.Cost.Containers["control-1"]
	if !w.Cost.Valid || len(w.Cost.Containers) != 3 || r == nil || b == nil || c == nil ||
		r.CPULimit != 1 || r.MemoryLimit != 1<<30 ||
		b.CPULimit != 1 || b.MemoryLimit != 512<<20 ||
		c.CPULimit != 0.5 || c.MemoryLimit != 512<<20 ||
		w.ReaderCPU <= 0 || w.ReaderCPU != r.CPUSeconds ||
		w.CombinedCPU != w.Cost.CPUSeconds || w.CombinedCPU < w.ReaderCPU {
		return ""
	}
	return r.ID
}

func (w pruningWork) metrics() map[string]float64 {
	return map[string]float64{
		"objects": float64(w.Files), "parquet_objects": float64(w.ParquetFiles),
		"gets": float64(w.GET), "heads": float64(w.Head), "ranges": float64(w.Ranges),
		"bytes": float64(w.Bytes), "reader_cpu_s": w.ReaderCPU,
		"combined_cpu_s": w.CombinedCPU, "latency_ms": w.LatencyMS,
	}
}

func comparePruning(trials []pruningTrial) (pruningComparison, error) {
	result := pruningComparison{Cold: map[string]map[string]float64{}, Warm: map[string]map[string]float64{}, ColdRatio: map[string]float64{}}
	readers := map[string]bool{}
	if len(trials) != 6 {
		return result, fmt.Errorf("need three fresh pairs")
	}
	for i, trial := range trials {
		if i == 0 {
			result.AnswerSHA256 = trial.AnswerSHA256
		}
		if trial.Arm != []string{"two", "growth"}[i%2] || trial.Records != 41 || len(trial.Reads) != 4 || len(trial.AnswerSHA256) != 64 || trial.AnswerSHA256 != result.AnswerSHA256 {
			return result, fmt.Errorf("missing or mismatched trial %d", i)
		}
		var id string
		for j, w := range trial.Reads {
			reader := w.readerID()
			if reader == "" {
				return result, fmt.Errorf("invalid or changed resource envelope at trial %d read %d", i, j)
			}
			if j == 0 {
				if readers[reader] || w.Files < 1 || w.ParquetFiles < 1 || w.GET < 1 || w.Ranges < 1 || w.Ranges > w.GET || w.Bytes == 0 {
					return result, fmt.Errorf("missing cold evidence or reused reader at trial %d", i)
				}
				id = reader
				readers[id] = true
			} else if reader != id {
				return result, fmt.Errorf("reader changed during trial %d", i)
			}
			result.Verified++
		}
	}
	for _, arm := range []string{"two", "growth"} {
		cold, warm := map[string][]float64{}, map[string][]float64{}
		for _, trial := range trials {
			if trial.Arm != arm {
				continue
			}
			for j, w := range trial.Reads {
				bucket := cold
				if j > 0 {
					bucket = warm
				}
				for k, v := range w.metrics() {
					bucket[k] = append(bucket[k], v)
				}
			}
		}
		median := func(series map[string][]float64) map[string]float64 {
			m := map[string]float64{}
			for k, v := range series {
				slices.Sort(v)
				m[k] = v[len(v)/2]
			}
			return m
		}
		result.Cold[arm], result.Warm[arm] = median(cold), median(warm)
	}
	result.Pass = true
	for _, name := range []string{"objects", "gets", "ranges", "bytes", "reader_cpu_s", "combined_cpu_s"} {
		result.ColdRatio[name] = result.Cold["growth"][name] / result.Cold["two"][name]
		if result.ColdRatio[name] > 4 {
			result.Pass = false
		}
	}
	return result, nil
}

func readPruningTrials(t *testing.T, dir string) []pruningTrial {
	t.Helper()
	var trials []pruningTrial
	for n := 1; n <= 3; n++ {
		for _, arm := range []string{"two", "growth"} {
			var trial pruningTrial
			b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%s-%d.json", arm, n)))
			if err != nil {
				t.Fatal(err)
			}
			if err = json.Unmarshal(b, &trial); err != nil {
				t.Fatal(err)
			}
			trials = append(trials, trial)
		}
	}
	return trials
}

func TestPruningBoundaries(t *testing.T) {
	trials := readPruningTrials(t, "pruning-2026-12-14")
	if r, err := comparePruning(trials); err != nil || !r.Pass || r.Verified != 24 {
		t.Fatal("saved evidence", err)
	}
	for _, i := range []int{1, 3, 5} {
		trials[i].Reads[0].Bytes = 4 * trials[i-1].Reads[0].Bytes
	}
	if r, err := comparePruning(trials); err != nil || !r.Pass {
		t.Fatal("exact threshold rejected", err)
	}
	for _, i := range []int{1, 3, 5} {
		trials[i].Reads[0].Bytes++
	}
	if r, err := comparePruning(trials); err != nil || r.Pass {
		t.Fatal("warm cache hid cold bytes", err)
	}
	trials[0].Reads[0].Ranges = 0
	if _, err := comparePruning(trials); err == nil {
		t.Fatal("missing cold range evidence accepted")
	}
}

func TestPruningComparison(t *testing.T) {
	dir := os.Getenv("READ_PRUNING_COMPARE")
	if dir == "" {
		t.Skip("requires saved pruning trials")
	}
	trials := readPruningTrials(t, dir)
	result, err := comparePruning(trials)
	if err != nil {
		t.Fatal(err)
	}
	savePruning(t, filepath.Join(dir, "comparison.json"), result)
	t.Logf("verified=%d cold ratios=%v", result.Verified, result.ColdRatio)
	if !result.Pass {
		t.Error("selective read work exceeded the 4x budget")
	}
}

func TestPruningAccounting(t *testing.T) {
	event := pruningHTTP{}
	event.Request.Path = "/trino-application/a.parquet"
	event.Request.Method = "GET"
	event.Response.Status = 206
	counters := capacitymetrics.Report{BucketCounters: map[string]uint64{`minio_api_requests_total{name="GetObject"}`: 2, `minio_api_requests_traffic_sent_bytes{type="s3"}`: 4096}}
	w := pruningWork{Cost: counters}
	if err := w.reconcile([]pruningHTTP{event, event}); err != nil || w.Files != 1 || w.Ranges != 2 || w.Bytes != 4096 {
		t.Fatal("invalid range accounting", err, w)
	}
	if err := (&pruningWork{Cost: counters}).reconcile([]pruningHTTP{event}); err == nil {
		t.Fatal("dropped trace accepted")
	}
	event.Request.Path = "/another-bucket/a.parquet"
	if err := (&pruningWork{Cost: counters}).reconcile([]pruningHTTP{event, event}); err == nil {
		t.Fatal("foreign reads accepted")
	}
}
