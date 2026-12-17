package readcapacity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

// Readers poll the destination. Opening it for redirection before cat
// receives stdin exposes an empty or partial timestamp. Rename within the
// same directory only after cat has closed the complete file.
const publishCapacityStart = `set -e
cat > "$1.pending"
mv "$1.pending" "$1"`

func TestCapacityStartAtomic(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dest := filepath.Join(t.TempDir(), "start")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	cmd := exec.CommandContext(ctx, "sh", "-c", publishCapacityStart, "publish-start", dest)
	cmd.Stdin = r
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	})
	stamp, _ := json.Marshal(time.Now().UTC())
	if _, err = w.Write(stamp[:1]); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(dest); !os.IsNotExist(err) {
			t.Fatal("start visible before EOF", err)
		}
		if info, err := os.Stat(dest + ".pending"); err == nil && info.Size() == 1 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("timestamp staging failed")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err = w.Write(stamp[1:]); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dest); err != nil || string(got) != string(stamp) {
		t.Fatalf("invalid timestamp %q: %v", got, err)
	}
}

const retainedLargeProof = "d1e91c94bd0582905f74a46f6ea4f20a90a512e344999f7f8e8476f4aa534684"

type largeQuery struct {
	Kind            string
	Proof           string
	StartedMS       int64 `json:"started_ms"`
	FinishedMS      int64 `json:"finished_ms"`
	Seconds         float64
	Exact, Complete bool
	Strategy        string
	Peak            int64 `json:"memory_peak_bytes"`
	Spill           int64 `json:"spill_bytes"`
	Accounting      bool  `json:"accounting_complete"`
}
type largeWorker struct {
	Name, Log, Error string
	StartOffsetMS    *int64
	Queries          []largeQuery
	Cgroup           map[string]string
}
type externalCapacityReport struct {
	Live            *liveSuite `json:",omitempty"`
	Protocol        string
	API             armReport
	Workers         []largeWorker
	LargeExactQPS   float64
	LargeP95Seconds float64
	Pass            bool
}

func gradeLargeCapacity(r *externalCapacityReport) {
	window := r.API.window()
	expected := 296
	if r.Live != nil {
		expected *= r.API.CorpusMultiplier
	}
	r.Pass = r.API.Pass && (r.API.Readers == 1 || r.API.Readers == 2) && len(r.Workers) == r.API.Readers && r.API.SeedAdmitted == expected && r.API.SetupCost != nil && r.API.SetupCost.Valid && r.API.MeasurementCost != nil && r.API.MeasurementCost.Valid
	if r.API.MeasurementCost != nil {
		bucket := r.API.MeasurementCost.Containers["objects-1"]
		if bucket == nil || bucket.CPULimit != 2 || bucket.MemoryLimit != 512<<20 || bucket.RuntimeSettings["MINIO_MEMLIMIT"] != "256MiB" || bucket.RuntimeSettings["MINIO_ILM_EXPIRATION_WORKERS"] != "1" || bucket.RuntimeSettings["MINIO_API_REPLICATION_MAX_WORKERS"] != "1" || bucket.RuntimeSettings["MINIO_API_REPLICATION_MAX_LRG_WORKERS"] != "1" {
			r.Pass = false
		}
	}
	var lat []float64
	count := 0
	for _, worker := range r.Workers {
		if r.API.MeasurementCost != nil {
			cost := r.API.MeasurementCost.Containers[worker.Name+"-1"]
			if cost == nil || cost.CPULimit != 1 || cost.MemoryLimit != 512<<20 {
				r.Pass = false
			}
		}
		kinds := map[string]bool{}
		spilled := false
		if worker.Error != "" || worker.StartOffsetMS == nil || *worker.StartOffsetMS < 0 || *worker.StartOffsetMS > 250 || len(worker.Queries) < 2 || worker.Cgroup["memory.swap.current"] != "0\n" {
			r.Pass = false
		}
		peak, err := strconv.ParseInt(strings.TrimSpace(worker.Cgroup["memory.peak"]), 10, 64)
		if err != nil || peak <= 0 || peak > 512<<20 {
			r.Pass = false
		}
		events := map[string]string{}
		for _, line := range strings.Split(worker.Cgroup["memory.events"], "\n") {
			if f := strings.Fields(line); len(f) == 2 {
				events[f[0]] = f[1]
			}
		}
		if events["oom"] != "0" || events["oom_kill"] != "0" {
			r.Pass = false
		}
		for _, q := range worker.Queries {
			good := q.Proof == retainedLargeProof && q.Exact && q.Complete && q.Accounting && q.Seconds > 0 && q.Seconds < 20 && q.Peak > 0 && q.Peak <= 512<<20 && q.Spill >= 0 && q.Spill <= 1<<30 && strings.HasSuffix(q.Strategy, "_artifact") && !strings.Contains(q.Strategy, "raw") && q.StartedMS >= 0 && q.FinishedMS > q.StartedMS && q.StartedMS < window.Milliseconds() && (q.Kind == "sum" || q.Kind == "groups")
			if !good {
				r.Pass = false
			}
			if good && worker.StartOffsetMS != nil && q.FinishedMS+*worker.StartOffsetMS <= window.Milliseconds() {
				count++
			}
			lat = append(lat, q.Seconds)
			kinds[q.Kind] = true
			spilled = spilled || q.Spill > 0
		}
		if !kinds["sum"] || !kinds["groups"] || !spilled {
			r.Pass = false
		}
	}
	r.LargeExactQPS = float64(count) / window.Seconds()
	if len(lat) > 0 {
		sort.Float64s(lat)
		r.LargeP95Seconds = lat[(95*len(lat)+99)/100-1]
	}
}

func readLargeWorker(w *largeWorker) error {
	b, err := os.ReadFile(w.Log)
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if _, s, ok := strings.Cut(line, "external_capacity_query "); ok {
			var q largeQuery
			if err := json.Unmarshal([]byte(s), &q); err != nil {
				return err
			}
			w.Queries = append(w.Queries, q)
		}
		if _, s, ok := strings.Cut(line, "external_capacity_started "); ok {
			var r struct {
				Offset int64 `json:"offset_ms"`
			}
			if err := json.Unmarshal([]byte(s), &r); err != nil {
				return err
			}
			w.StartOffsetMS = &r.Offset
		}
		if _, s, ok := strings.Cut(line, "external_capacity_cgroup "); ok {
			if err := json.Unmarshal([]byte(s), &w.Cgroup); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestExternalMemoryCapacityArm(t *testing.T) {
	if os.Getenv("READ_EXTERNAL_CAPACITY") != "1" {
		t.Skip("explicit matched API/large-reader deployment")
	}
	n, err := strconv.Atoi(os.Getenv("READ_CAPACITY_READERS"))
	if err != nil || (n != 1 && n != 2) {
		t.Fatal("one or two units required")
	}
	path := os.Getenv("READ_CAPACITY_REPORT")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal("new report required", err)
	}
	defer file.Close()
	r := externalCapacityReport{Protocol: "external-capacity-protocol.json"}
	growth := 1
	if os.Getenv("READ_LIVE_GROWTH") != "" {
		growth, err = strconv.Atoi(os.Getenv("READ_LIVE_GROWTH"))
		if err != nil || (growth != 1 && growth != 16) || growth == 16 && n != 2 || os.Getenv("CAPACITY_SPARK_PREPARATION_URL") == "" {
			t.Fatal("invalid live profile")
		}
		r.Protocol = "live-growth-protocol.json"
		r.Live = newLiveSuite(t)
		if os.Getenv("READ_SUSTAINED_GROWTH") == "1" {
			r.Protocol = sustainedProtocol
			r.Live.sustained = true
		}
	}
	defer func() {
		if err := json.NewEncoder(file).Encode(r); err != nil {
			t.Error(err)
		}
	}()
	docker := func(ctx context.Context, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "docker", append([]string{"--context", "colima-json-capacity"}, args...)...)
	}
	var done []chan error
	load := &capacityLoad{SetupTimeout: 5 * time.Minute}
	for i := 0; i < n; i++ {
		load.Names = append(load.Names, fmt.Sprintf("external-capacity-reader%d", i+1))
	}
	load.Ready = func(ctx context.Context) error {
		for i, name := range load.Names[:n] {
			wire, err := docker(ctx, "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}", name).Output()
			if err != nil || strings.TrimSpace(string(wire)) != "1000000000 536870912 536870912" {
				return fmt.Errorf("wrong reader limits: %s %v", wire, err)
			}
			w := largeWorker{Name: name, Log: filepath.Join(filepath.Dir(path), fmt.Sprintf("large-%d-%d.log", n, i+1))}
			log, err := os.OpenFile(w.Log, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			flag, timeout := "0", "3m10s"
			if r.Protocol == sustainedProtocol {
				flag, timeout = "1", "20m10s"
			}
			cmd := docker(ctx, "exec", "-e", "QUERY_EXTERNAL_CAPACITY_WORKER=1", "-e", "QUERY_EXTERNAL_SUSTAINED="+flag, "-e", "GOMAXPROCS=1", name, "/tmp/external-memory.test", "-test.run=^TestExternalMemoryCapacityWorker$", "-test.v", "-test.count=1", "-test.timeout="+timeout)
			cmd.Stdout, cmd.Stderr = log, log
			if err := cmd.Start(); err != nil {
				log.Close()
				return err
			}
			ch := make(chan error, 1)
			done = append(done, ch)
			r.Workers = append(r.Workers, w)
			go func() { err := cmd.Wait(); log.Close(); ch <- err }()
		}
		deadline := time.Now().Add(20 * time.Second)
		for _, name := range load.Names[:n] {
			for docker(ctx, "exec", name, "test", "-f", "/tmp/external-capacity-ready").Run() != nil {
				if time.Now().After(deadline) {
					return fmt.Errorf("large reader readiness: %s", name)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		return nil
	}
	load.Start = func(ctx context.Context, start time.Time) error {
		b, _ := json.Marshal(start)
		for _, name := range load.Names[:n] {
			cmd := docker(ctx, "exec", "-i", name, "sh", "-c", publishCapacityStart, "publish-start", "/tmp/external-capacity-start")
			cmd.Stdin = strings.NewReader(string(b))
			if err := cmd.Run(); err != nil {
				return err
			}
		}
		t.Logf("common measurement start=%s units=%d", start.UTC().Format(time.RFC3339Nano), n)
		return nil
	}
	load.Finish = func() error {
		var errs []error
		for i, ch := range done {
			if err := <-ch; err != nil {
				r.Workers[i].Error = err.Error()
				errs = append(errs, err)
			}
			if err := readLargeWorker(&r.Workers[i]); err != nil {
				r.Workers[i].Error += err.Error()
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	if r.Live != nil {
		load.Live = r.Live
		load.SetupTimeout = 15 * time.Minute
		workers := load.Names
		load.Names = append(slices.Clone(workers), largeMutationAccountingNames()[len(accountingNames(1)):]...)
	}
	r.API = runConfiguredArmWithLoad(t, n, growth, load)
	gradeLargeCapacity(&r)
	if r.Live != nil {
		r.Pass = r.Pass && r.Live.Pass && r.Live.AdditionalRecords == 49*growth
		for _, o := range r.Live.Questions {
			t.Logf("live available=%t plan=%t source=%t exact=%t calls=%d elapsed=%d status=%s", o.Available, o.PlanCorrect, o.SourceVerified, o.Exact, o.Calls, o.ElapsedMS, o.Status)
		}
	}
	t.Logf("pass=%t API_QPS=%.3f large_QPS=%.3f large_p95=%.3f setup=%s load=%s", r.Pass, r.API.ExactQPS, r.LargeExactQPS, r.LargeP95Seconds, r.API.SetupError, r.API.LoadError)
	if !r.Pass {
		t.Error("frozen combined capacity arm rejected; preserve report")
	}
}

func TestExternalCapacityGrader(t *testing.T) {
	r := externalCapacityReport{API: armReport{Pass: true, Readers: 1}, Workers: []largeWorker{{Name: "missing evidence"}}}
	gradeLargeCapacity(&r)
	if r.Pass {
		t.Fatal("missing cost, clock, source and memory evidence accepted")
	}
	valid := func() externalCapacityReport {
		offset := int64(0)
		return externalCapacityReport{API: armReport{Pass: true, Readers: 1, SeedAdmitted: 296, SetupCost: &capacitymetrics.Report{Valid: true}, MeasurementCost: &capacitymetrics.Report{Valid: true, Containers: map[string]*capacitymetrics.ContainerCost{
			"objects-1": {CPULimit: 2, MemoryLimit: 512 << 20, RuntimeSettings: map[string]string{"MINIO_MEMLIMIT": "256MiB", "MINIO_ILM_EXPIRATION_WORKERS": "1", "MINIO_API_REPLICATION_MAX_WORKERS": "1", "MINIO_API_REPLICATION_MAX_LRG_WORKERS": "1"}},
			"worker-1":  {CPULimit: 1, MemoryLimit: 512 << 20},
		}}}, Workers: []largeWorker{{Name: "worker", StartOffsetMS: &offset, Cgroup: map[string]string{"memory.peak": "300000000\n", "memory.swap.current": "0\n", "memory.events": "oom 0\noom_kill 0\n"}, Queries: []largeQuery{
			{Kind: "sum", Proof: retainedLargeProof, StartedMS: 0, FinishedMS: 10000, Seconds: 10, Exact: true, Complete: true, Strategy: "pinned_typed_array_artifact", Peak: 300000000, Spill: 100, Accounting: true},
			{Kind: "groups", Proof: retainedLargeProof, StartedMS: 10000, FinishedMS: 20000, Seconds: 10, Exact: true, Complete: true, Strategy: "pinned_typed_array_artifact", Peak: 300000000, Spill: 100, Accounting: true},
		}}}}
	}
	r = valid()
	gradeLargeCapacity(&r)
	if !r.Pass || r.LargeExactQPS != 2.0/60 {
		t.Fatal("complete evidence rejected", r)
	}
	for _, damage := range []func(*externalCapacityReport){
		func(r *externalCapacityReport) { r.Workers[0].Queries[0].Exact = false },
		func(r *externalCapacityReport) { r.Workers[0].Queries[0].Proof = "different" },
		func(r *externalCapacityReport) { r.Workers[0].Queries[0].Seconds = 20 },
		func(r *externalCapacityReport) { r.Workers[0].Cgroup["memory.peak"] = "536870913" },
		func(r *externalCapacityReport) { r.Workers[0].Cgroup["memory.events"] = "oom 1\noom_kill 1\n" },
		func(r *externalCapacityReport) { r.API.MeasurementCost.Valid = false },
		func(r *externalCapacityReport) { r.API.MeasurementCost.Containers["objects-1"].CPULimit = 3 },
		func(r *externalCapacityReport) { *r.Workers[0].StartOffsetMS = 251 },
	} {
		r = valid()
		damage(&r)
		gradeLargeCapacity(&r)
		if r.Pass {
			t.Fatal("damaged measurement accepted")
		}
	}
	r = valid()
	r.Workers[0].Queries[1].FinishedMS = 61000
	gradeLargeCapacity(&r)
	if r.LargeExactQPS != 1.0/60 {
		t.Fatal("trailing answer counted as in-window throughput")
	}
}

func compareExternalCapacity(one, two externalCapacityReport) (bool, float64, float64) {
	ok, api, large := capacitySpeedup(one, two)
	return one.Pass && two.Pass && ok, api, large
}

// Report throughput independently of answer quality. Both are mandatory
// for acceptance, but a model failure is not evidence of reader saturation.
func capacitySpeedup(one, two externalCapacityReport) (bool, float64, float64) {
	apiRatio, largeRatio := 0.0, 0.0
	if one.API.ExactQPS > 0 {
		apiRatio = two.API.ExactQPS / one.API.ExactQPS
	}
	if one.LargeExactQPS > 0 {
		largeRatio = two.LargeExactQPS / one.LargeExactQPS
	}
	// Compare integer completions over the same window so nine/six
	// does not fail the exact 1.5 boundary through floating-point division.
	seconds := one.API.window().Seconds()
	meets := func(a, b float64) bool {
		return one.API.window() == two.API.window() && a > 0 && 2*int64(math.Round(b*seconds)) >= 3*int64(math.Round(a*seconds))
	}
	return one.API.Readers == 1 && two.API.Readers == 2 && meets(one.API.ExactQPS, two.API.ExactQPS) && meets(one.LargeExactQPS, two.LargeExactQPS), apiRatio, largeRatio
}

func TestExternalCapacityComparison(t *testing.T) {
	one := externalCapacityReport{Pass: true, API: armReport{Readers: 1, ExactQPS: 10}, LargeExactQPS: .1}
	two := externalCapacityReport{Pass: true, API: armReport{Readers: 2, ExactQPS: 15}, LargeExactQPS: .15}
	if ok, _, _ := compareExternalCapacity(one, two); !ok {
		t.Fatal("complete matched comparison rejected")
	}
	two.LargeExactQPS = .1
	if ok, _, _ := compareExternalCapacity(one, two); ok {
		t.Fatal("small-query throughput hid large-query failure")
	}
}

func TestReportExternalCapacityPair(t *testing.T) {
	if os.Getenv("READ_EXTERNAL_CAPACITY_COMPARE") != "1" {
		t.Skip("explicit completed pair")
	}
	dir := os.Getenv("READ_EXTERNAL_CAPACITY_DIRECTORY")
	read := func(name string) externalCapacityReport {
		var r externalCapacityReport
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	one, two := read("one.json"), read("two.json")
	pass, apiRatio, largeRatio := compareExternalCapacity(one, two)
	f, err := os.OpenFile(filepath.Join(dir, "pair.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	report := struct {
		Pass                         bool
		APIQPSRatio, LargeQPSRatio   float64
		OnePass, TwoPass             bool
		OneSetupError, TwoSetupError string
		Protocol                     string
	}{pass, apiRatio, largeRatio, one.Pass, two.Pass, one.API.SetupError, two.API.SetupError, "../external-capacity-protocol.json"}
	if err := json.NewEncoder(f).Encode(report); err != nil {
		t.Fatal(err)
	}
	t.Logf("pass=%t API ratio=%.3f large ratio=%.3f", pass, apiRatio, largeRatio)
	if !pass {
		t.Error("frozen combined capacity pair rejected")
	}
}
