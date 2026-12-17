package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Fixed generated records, identical across resource levels. Random payloads
// prevent repeated strings from making the physical-volume ladder fictitious.
func volumeRaw(i int) string {
	padding := make([]byte, 48<<10)
	_, _ = rand.New(rand.NewSource(int64(7919 + i))).Read(padding)
	country, sponsor, artifact := "US", "patron", "painting"
	checks := `[{"kind":"approved","active":true}]`
	switch i % 8 {
	case 2:
		country = "CA"
	case 3:
		sponsor = "inactive"
	case 4:
		artifact = "sculpture"
	case 5:
		checks = `[{"kind":"approved","active":false},{"kind":"other","active":true}]`
	case 6:
		checks = `[{"kind":"approved","active":false}]`
	case 7:
		checks = `[{"kind":"other","active":true}]`
	}
	amount := int64(i + 1)
	if i == 0 {
		amount = 9007199254740993
	}
	return fmt.Sprintf(` {"recordKey":"r%06d","country":%q,"venue":"hall","sponsor":%q,"artifact":%q,"cost":%d,"checks":%s,"heartbeat":0,"padding":%q} `, i, country, sponsor, artifact, amount, checks, base64.StdEncoding.EncodeToString(padding))
}

func volumeWant(n int, mode string) collectionapi.Result {
	out := collectionapi.Result{Complete: true}
	sum := new(big.Int)
	for i := 0; i < n; i++ {
		if i%8 > 1 {
			continue
		}
		out.Count++
		v := int64(i + 1)
		if i == 0 {
			v = 9007199254740993
		}
		sum.Add(sum, big.NewInt(v))
	}
	if mode == "sum" {
		v := sum.String()
		out.Sum = &v
	}
	if mode == "records" {
		out.Count = 1
		out.Records = []collectionapi.QueryRecord{{ID: "r000000", Raw: volumeRaw(0)}}
	}
	return out
}

func gradeVolume(n int, mode string, got collectionapi.Result) error {
	want := volumeWant(n, mode)
	if !got.Complete || got.Page != nil || got.Count != want.Count || len(got.Groups) != 0 || len(got.Records) != len(want.Records) {
		return fmt.Errorf("wrong/incomplete volume result: mode=%s count=%d want=%d", mode, got.Count, want.Count)
	}
	if (got.Sum == nil) != (want.Sum == nil) || got.Sum != nil && *got.Sum != *want.Sum {
		return fmt.Errorf("wrong exact sum")
	}
	if mode == "records" && got.Records[0] != want.Records[0] {
		return fmt.Errorf("original record differs")
	}
	return nil
}

func TestVolumeOracle(t *testing.T) {
	for _, n := range []int{512, 2048} {
		for _, mode := range []string{"count", "sum", "records"} {
			v := volumeWant(n, mode)
			if err := gradeVolume(n, mode, v); err != nil {
				t.Fatal(err)
			}
			v.Count++
			if gradeVolume(n, mode, v) == nil {
				t.Fatal("wrong answer accepted")
			}
		}
	}
	if volumeRaw(0) != volumeRaw(0) || volumeRaw(0) == volumeRaw(1) || len(volumeRaw(0)) < 64<<10 {
		t.Fatal("payload not stable/distinct/large")
	}
	var d map[string]json.RawMessage
	if json.Unmarshal([]byte(volumeRaw(5)), &d) != nil || !strings.Contains(string(d["checks"]), `"active":false`) {
		t.Fatal("missing split-element trap")
	}
}

func TestLakeQuestionVolume(t *testing.T)     { runQuestionVolume(t, false) }
func TestLakeQuestionVolumeLive(t *testing.T) { runQuestionVolume(t, true) }

// One diagnostic over retained data; no model calls or reseeding. Exposes the
// internal error hidden by the intentionally generic public 503 response.
func TestLakeVolumeDiagnostic(t *testing.T) {
	warehouse := os.Getenv("LAKE_VOLUME_DIAGNOSTIC")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained-fixture diagnosis")
	}
	ctx := context.Background()
	rows := 512
	if os.Getenv("LAKE_VOLUME_DIAGNOSTIC_ROWS") == "2048" {
		rows = 2048
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	for _, col := range []string{"exhibitions", "venues", "sponsors", "artifacts"} {
		g := h.ready("primary", col, nil)
		f.generations[col] = g
		f.fields[col] = map[string]string{}
		for _, field := range h.fields("primary", col, g) {
			f.fields[col][field.Path] = field.ID
		}
	}
	q := f.query("exhibitions", []string{"exhibitions", "venues", "sponsors", "artifacts"}, []string{"venue", "sponsor", "artifact"})
	q.Plan.Mode = "count"
	q.Plan.Predicates = []queryspec.Predicate{f.pred("venues", `$["accessible"]`, "eq", "true"), f.pred("sponsors", `$["active"]`, "eq", "true"), f.pred("artifacts", `$["medium"]`, "eq", `"oil"`), f.pred("exhibitions", `$["checks"][]["kind"]`, "eq", `"approved"`), f.pred("exhibitions", `$["checks"][]["active"]`, "eq", "true")}
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"count", "sum", "records"} {
		// Retained-array confirmation is a cold-reader check, not a warmed
		// query retry or a newly seeded easier dataset.
		if os.Getenv("LAKE_VOLUME_DIAGNOSTIC_ARRAY") == "1" {
			h.close()
			h.open()
			h.stop()
			h.stop = nil
		}
		ports, err := lakerecords.NewCollectionAPI(a, h.r, repo)
		if err != nil {
			t.Fatal(err)
		}
		candidate := q
		candidate.Plan.Mode = mode
		if mode == "sum" {
			candidate.Plan.SumField = f.fields["exhibitions"][`$["cost"]`]
		}
		if mode == "records" {
			candidate.Plan.Predicates = append(append([]queryspec.Predicate(nil), q.Plan.Predicates...), f.pred("exhibitions", `$["recordKey"]`, "eq", `"r000000"`))
		}
		start := time.Now()
		queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		out, err := ports.Execute(queryCtx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}, candidate)
		cancel()
		t.Logf("volume_diagnostic warehouse=%s mode=%s elapsed_ms=%d count=%d complete=%t error=%v", warehouse, mode, time.Since(start).Milliseconds(), out.Count, out.Complete, err)
		if status, e := os.ReadFile("/proc/self/status"); e == nil {
			for _, line := range strings.Split(string(status), "\n") {
				if strings.HasPrefix(line, "VmHWM:") {
					t.Logf("process_peak_rss_cumulative mode=%s %s container_limit=%s", mode, line, capacityFile("memory.max"))
				}
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		raw := volumeRaw
		if os.Getenv("LAKE_VOLUME_DIAGNOSTIC_ARRAY") == "1" {
			raw = coldArrayRaw
		}
		if err = gradeColdVolume(rows, mode, raw, out); err != nil {
			t.Fatal(err)
		}
	}
}

func runQuestionVolume(t *testing.T, live bool) {
	runQuestionVolumeOptions(t, live, volumeQualification{sizes: []int{512, 2048}, raw: volumeRaw})
}

func runQuestionVolumeOptions(t *testing.T, live bool, options volumeQualification) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit frozen volume qualification")
	}
	cpu := os.Getenv("LAKE_VOLUME_CPUS")
	if (cpu != "1" && cpu != "2") || capacityFile("cpu.max") != cpu+"00000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("resource mismatch", cpu, capacityFile("cpu.max"))
	}
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, v := range build.Settings {
			if v.Key == "-race" && v.Value == "true" {
				t.Fatal("release build required")
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	warehouse, db, _, _, _ := queueFixture(t)
	meter := &publicationMeter{objects: map[string]publicationObjectCost{}}
	target, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(target)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		path := r.URL.Path
		meter.add(path, 1, 0, 0)
		if r.Body != nil {
			r.Body = &publicationBody{r.Body, func(n int) { meter.add(path, 0, 0, int64(n)) }}
		}
	}
	proxy.ModifyResponse = func(r *http.Response) error {
		path := r.Request.URL.Path
		r.Body = &publicationBody{r.Body, func(n int) { meter.add(path, 0, int64(n), 0) }}
		return nil
	}
	bucket := httptest.NewServer(proxy)
	defer bucket.Close()
	open := recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(bucket.URL, "http://"))
	store, err := lakerecords.New(open, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	var provider collectionapi.ModelProvider
	var calls atomic.Int64
	if live {
		p, e := modelwire.FromEnv(os.Getenv)
		if e != nil || p == nil {
			t.Fatal("provider required")
		}
		defer p.Client().CloseIdleConnections()
		provider = p
		t.Logf("volume_model=%s", p.PublicConfig().Model)
	}
	var chosen collectionapi.Query
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, b []byte, schema map[string]any) ([]byte, error) {
		calls.Add(1)
		if live {
			return provider.ProposeStructured(ctx, instructions, b, schema)
		}
		var m struct {
			Version       string                          `json:"version"`
			Searches      []collectionapi.DiscoverySearch `json:"searches"`
			QueryMetadata *collectionapi.QuestionContext  `json:"query_metadata"`
		}
		if e := json.Unmarshal(b, &m); e != nil {
			return nil, e
		}
		d := map[string]any{"status": "query", "plan": chosen.Plan}
		if m.Version == "collection-discovery-v1" {
			scope := []string{"exhibitions", "venues", "sponsors", "artifacts"}
			if len(m.Searches) == 0 {
				d = map[string]any{"action": "resolve", "collection": "exhibitions"}
			} else if m.QueryMetadata != nil {
				d = map[string]any{"action": "query", "collections": scope, "plan": chosen.Plan}
			} else {
				d = map[string]any{"action": "select", "collections": scope}
			}
		}
		return json.Marshal(map[string]any{"version": m.Version, "decision": d})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	col := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}
	// HTTP normally provisions a collection before admission. Bulk fixture setup
	// uses the same store contract explicitly while HTTP workers are stopped.
	if err := store.EnsureCollection(ctx, col); err != nil {
		t.Fatal(err)
	}
	sha := sha256.New()
	var rawBytes int64
	previous := 0
	for _, n := range options.sizes {
		seedStart := time.Now()
		if h.server != nil {
			h.close()
		}
		for begin := previous; begin < n; begin += 64 {
			var batch []lakerecords.Write
			for i := begin; i < min(begin+64, n); i++ {
				raw := options.raw(i)
				sha.Write([]byte(raw))
				rawBytes += int64(len(raw))
				batch = append(batch, newQueueWrite(t, a, col, fmt.Sprintf("r%06d", i), raw))
			}
			publishQueue(t, a, batch...)
		}
		seedMS := time.Since(seedStart).Milliseconds()
		if options.layoutLoad {
			qualifyVolumeLayout(t, ctx, warehouse, n)
		}
		schemaStart := time.Now()
		h.open()
		g := h.ready("primary", "exhibitions", nil)
		f.generations["exhibitions"] = g
		f.fields["exhibitions"] = map[string]string{}
		for _, field := range h.fields("primary", "exhibitions", g) {
			f.fields["exhibitions"][field.Path] = field.ID
		}
		schemaMS := time.Since(schemaStart).Milliseconds()
		if previous == 0 {
			f.seed("venues", map[string]string{"good": `{"country":"US","code":"hall","accessible":true}`, "duplicate": `{"country":"US","code":"hall","accessible":true}`, "wrong": `{"country":"CA","code":"hall","accessible":false}`})
			f.seed("sponsors", map[string]string{"good": `{"code":"patron","active":true}`, "wrong": `{"code":"inactive","active":false}`})
			f.seed("artifacts", map[string]string{"good": `{"code":"painting","medium":"oil"}`, "wrong": `{"code":"sculpture","medium":"stone"}`})
			def := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "exhibitions", Generation: g.Generation}, Right: schemacatalog.RelationEndpoint{Collection: "venues", Generation: f.generations["venues"].Generation}}
			for _, pair := range [][2]string{{"country", "country"}, {"venue", "code"}} {
				def.Pairs = append(def.Pairs, schemacatalog.RelationPair{Left: f.fields["exhibitions"][fmt.Sprintf("$[%q]", pair[0])], Right: f.fields["venues"][fmt.Sprintf("$[%q]", pair[1])], Type: "string"})
			}
			h.metadata("primary", "PUT", "relationships/venue", schemacatalog.RelationWrite{Definition: def}, 200)
			h.metadata("primary", "POST", "relationships/venue/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
			f.relation("sponsor", "exhibitions", "sponsors", `$["sponsor"]`, `$["code"]`, "")
			f.relation("artifact", "exhibitions", "artifacts", `$["artifact"]`, `$["code"]`, "")
		}
		// Real live-file compressed column bytes, not logical padding or catalog entries.
		engine, e := open(ctx)
		if e != nil {
			t.Fatal(e)
		}
		snap, e := lakeQueryLoader(t, warehouse)(ctx, ingestTable("exhibitions"))
		if e != nil {
			t.Fatal(e)
		}
		rows, e := engine.QueryContext(ctx, `SELECT file_path FROM iceberg_metadata(?) WHERE status!='DELETED'`, snap.MetadataLocation)
		if e != nil {
			t.Fatal(e)
		}
		var files []string
		for rows.Next() {
			var path string
			if e = rows.Scan(&path); e != nil {
				t.Fatal(e)
			}
			files = append(files, path)
		}
		if e = rows.Err(); e != nil {
			t.Fatal(e)
		}
		rows.Close()
		var compressed int64
		for _, path := range files {
			var size int64
			if e = engine.QueryRowContext(ctx, `SELECT coalesce(sum(total_compressed_size),0) FROM parquet_metadata(?)`, path).Scan(&size); e != nil {
				t.Fatal(e)
			}
			compressed += size
		}
		engine.Close()
		if compressed < int64(n)*(32<<10) {
			t.Fatal("physical payload unexpectedly small", compressed)
		}
		t.Logf("volume_dataset cpu=%s rows=%d raw_bytes=%d parquet_compressed_column_bytes=%d live_files=%d sha256=%x seed_ms=%d schema_ms=%d", cpu, n, rawBytes, compressed, len(files), sha.Sum(nil), seedMS, schemaMS)
		var queries []collectionapi.Query
		var snapshots []collectionapi.QuerySnapshot
		for _, mode := range []string{"count", "sum", "records"} {
			q := f.query("exhibitions", []string{"exhibitions", "venues", "sponsors", "artifacts"}, []string{"venue", "sponsor", "artifact"})
			q.Plan.Mode = mode
			q.Plan.Predicates = []queryspec.Predicate{f.pred("venues", `$["accessible"]`, "eq", "true"), f.pred("sponsors", `$["active"]`, "eq", "true"), f.pred("artifacts", `$["medium"]`, "eq", `"oil"`), f.pred("exhibitions", `$["checks"][]["kind"]`, "eq", `"approved"`), f.pred("exhibitions", `$["checks"][]["active"]`, "eq", "true")}
			condition := "exhibitions at accessible venues with active sponsors and oil artifacts, with a check whose kind is approved and active is true in that same check element. Match venues by both country and code."
			question := "How many distinct " + condition
			if mode == "sum" {
				q.Plan.SumField = f.fields["exhibitions"][`$["cost"]`]
				question = "What is the exact sum of cost across " + condition + " Count each exhibition once."
			}
			if mode == "records" {
				q.Plan.Predicates = append(q.Plan.Predicates, f.pred("exhibitions", `$["recordKey"]`, "eq", `"r000000"`))
				question = "Return original " + condition + " Also require recordKey equal to r000000."
			}
			if options.cold {
				runColdVolumeQuery(t, h, meter, q, n, compressed, options)
				continue
			}
			if options.layoutLoad && mode == "count" {
				runColdVolumeQuery(t, h, meter, q, n, compressed, options)
				h.close()
				h.open() // Resume ordinary workers for every question and loaded query.
			}
			chosen = q
			before := calls.Load()
			start := time.Now()
			b := h.metadata("primary", "POST", "questions", map[string]any{"question": question}, 200)
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil || out.Result == nil || out.Plan == nil || out.Status != "answered" || len(out.ExecutedQueries) != 1 {
				t.Fatal("volume question unavailable", string(b))
			}
			if out.Plan.Mode != mode || out.Plan.Collection != "exhibitions" {
				t.Fatal("wrong output")
			}
			if e := gradeColdVolume(n, mode, options.raw, *out.Result); e != nil {
				t.Fatal(e)
			}
			t.Logf("volume_question cpu=%s rows=%d live=%t mode=%s exact=true calls=%d elapsed_ms=%d context_bytes=%d", cpu, n, live, mode, calls.Load()-before, time.Since(start).Milliseconds(), out.ContextBytes)
			queries = append(queries, out.ExecutedQueries[0])
			assertQuestionReplay(t, h, out)
			b = h.expect("primary", "exhibitions", "POST", "/queries/snapshots/start", out.ExecutedQueries[0], "", 200)
			var pinned collectionapi.Result
			if json.Unmarshal(b, &pinned) != nil || pinned.Snapshot == nil {
				t.Fatal("missing snapshot", string(b))
			}
			if e := gradeColdVolume(n, mode, options.raw, pinned); e != nil {
				t.Fatal(e)
			}
			snapshots = append(snapshots, *pinned.Snapshot)
		}
		if !options.cold {
			runVolumeTrafficOptions(t, h, n, cpu, meter, queries, snapshots, options)
		}
		for _, s := range snapshots {
			h.expect("primary", s.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": s.Token}, "", 204)
		}
		previous = n
	}
}

func runVolumeTrafficOptions(t *testing.T, h *acceptanceHTTP, n int, cpu string, meter *publicationMeter, queries []collectionapi.Query, snapshots []collectionapi.QuerySnapshot, options volumeQualification) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	start := time.Now()
	if options.layoutLoad {
		t.Logf("layout_workload_boundary start unix_ms=%d", start.UnixMilli())
	}
	beforeCPU := capacityCPU()
	beforeIO := meter.snapshot()
	beforeDB := h.db.Stats()
	type answer struct {
		wave    int
		mode    string
		elapsed time.Duration
		body    []byte
		err     error
		writes  int64
	}
	waveCount, waveSpacing := volumeTrafficSchedule(options)
	answers := make(chan answer, waveCount*len(queries))
	writer := make(chan error, 1)
	var submitted atomic.Int64
	var wg sync.WaitGroup
	go func() {
		for i := 0; i < 12; i++ {
			due := start.Add(100*time.Millisecond + time.Duration(i)*time.Second)
			if e := workloadWait(ctx, due); e != nil {
				writer <- e
				return
			}
			if time.Since(due) > 250*time.Millisecond {
				writer <- fmt.Errorf("write schedule lag")
				return
			}
			id := "heartbeat"
			raw := fmt.Sprintf(`{"country":"ZZ","venue":"absent","sponsor":"none","artifact":"none","cost":999,"checks":[],"heartbeat":%d}`, n+i)
			if options.layoutLoad {
				id, raw = fmt.Sprintf("r%06d", n+i), options.raw(n+i)
			}
			admit, stop := context.WithTimeout(ctx, 2*time.Second)
			b, e := ingestHTTP(admit, h.server.URL, "exhibitions", id, "POST", "/operations", "", "", 201)
			var op struct {
				Operation string `json:"operation_id"`
			}
			if e == nil {
				e = json.Unmarshal(b, &op)
				if op.Operation == "" {
					e = fmt.Errorf("missing operation")
				}
			}
			if e == nil {
				_, e = ingestHTTP(admit, h.server.URL, "exhibitions", id, "PUT", "", raw, op.Operation, 202)
			}
			stop()
			if e != nil {
				writer <- e
				return
			}
			submitted.Add(1)
		}
		writer <- nil
	}()
	for wave := 0; wave < waveCount; wave++ {
		for k, q := range queries {
			wg.Add(1)
			go func(wave, k int, q collectionapi.Query) {
				defer wg.Done()
				if e := workloadWait(ctx, start.Add(time.Duration(1+waveSpacing*wave)*time.Second)); e != nil {
					answers <- answer{err: e}
					return
				}
				before := submitted.Load()
				began := time.Now()
				wire, _ := json.Marshal(map[string]any{"token": snapshots[k].Token, "query": q})
				endpoint := h.server.URL
				if len(options.replayEndpoints) != 0 {
					endpoint = options.replayEndpoints[k%len(options.replayEndpoints)]
				}
				b, e := volumeReplay(ctx, endpoint, wire)
				answers <- answer{wave, q.Plan.Mode, time.Since(began), b, e, submitted.Load() - before}
			}(wave, k, q)
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	ages := map[string]*ingestQueueAge{}
	var peak ingestBacklog
	var memory int64
loop:
	for {
		select {
		case <-done:
			break loop
		case <-tick.C:
			b, e := sampleIngest(ctx, h, ages)
			if e != nil {
				t.Fatal(e)
			}
			peak.Pending = max(peak.Pending, b.Pending)
			peak.SchemaPending = max(peak.SchemaPending, b.SchemaPending)
			peak.PublicationAgeMS = max(peak.PublicationAgeMS, b.PublicationAgeMS)
			peak.SchemaAgeMS = max(peak.SchemaAgeMS, b.SchemaAgeMS)
			m, _ := strconv.ParseInt(capacityFile("memory.current"), 10, 64)
			memory = max(memory, m)
		}
	}
	if e := <-writer; e != nil {
		t.Fatal(e)
	}
	if submitted.Load() != 12 {
		t.Fatal("missing writes")
	}
	close(answers)
	var latencies []int64
	overlaps := 0
	waves := map[int]bool{}
	var answerErr error
	unavailable, timeouts, invalid, wrong := 0, 0, 0, 0
	for a := range answers {
		t.Logf("volume_replay wave=%d mode=%s elapsed_ms=%d overlapping_writes=%d error=%v", a.wave, a.mode, a.elapsed.Milliseconds(), a.writes, a.err)
		if a.writes > 0 {
			overlaps++
			waves[a.wave] = true
		}
		if a.err != nil {
			unavailable++
			if volumeReplayTimeout(a.err) {
				timeouts++
			}
			answerErr = a.err
			continue
		}
		var got collectionapi.Result
		if json.Unmarshal(a.body, &got) != nil {
			invalid++
			answerErr = fmt.Errorf("invalid replay")
			t.Logf("volume_replay_invalid wave=%d mode=%s", a.wave, a.mode)
			continue
		}
		if e := gradeColdVolume(n, a.mode, options.raw, got); e != nil {
			wrong++
			answerErr = e
			t.Logf("volume_replay_inexact wave=%d mode=%s error=%v", a.wave, a.mode, e)
			continue
		}
		latencies = append(latencies, a.elapsed.Milliseconds())
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	drain := time.Now()
	for {
		b, e := sampleIngest(ctx, h, ages)
		if e != nil {
			t.Fatal(e)
		}
		if b.Pending == 0 && b.SchemaPending == 0 {
			break
		}
		if time.Since(drain) > 15*time.Second {
			t.Fatal("queues did not drain")
		}
		if e = workloadWait(ctx, time.Now().Add(100*time.Millisecond)); e != nil {
			t.Fatal(e)
		}
	}
	afterCPU := capacityCPU()
	for k, v := range beforeCPU {
		afterCPU[k] -= v
	}
	metrics := map[string]any{"cpu": cpu, "rows": n, "exact_replays": len(latencies), "writes": submitted.Load(), "requests_overlapping_admission": overlaps, "latency_ms": latencies, "elapsed_ms": time.Since(start).Milliseconds(), "io": publicationCost(beforeIO, meter.snapshot()), "cpu_stat": afterCPU, "memory_peak_sampled": memory, "backlog": peak, "drain_ms": time.Since(drain).Milliseconds(), "db_wait_ms": (h.db.Stats().WaitDuration - beforeDB.WaitDuration).Milliseconds()}
	metrics["offered_replays"], metrics["wave_count"], metrics["wave_spacing_seconds"] = waveCount*len(queries), waveCount, waveSpacing
	metrics["unavailable_replays"], metrics["timeout_replays"] = unavailable, timeouts
	metrics["invalid_replays"], metrics["wrong_replays"] = invalid, wrong
	b, _ := json.Marshal(metrics)
	t.Logf("volume_traffic %s", b)
	if options.layoutLoad {
		t.Logf("layout_workload_boundary end unix_ms=%d", time.Now().UnixMilli())
	}
	if answerErr != nil || len(latencies) != waveCount*len(queries) {
		t.Fatalf("inexact/unavailable replay: %v; passed %d/%d", answerErr, len(latencies), waveCount*len(queries))
	}
	if len(waves) != waveCount {
		t.Fatal("not all query waves overlapped admitted writes", len(waves))
	}
	if options.layoutLoad {
		checkLayoutCurrent(t, h, n+12, queries)
	}
}

// Only frozen schedules are allowed; the prior six/twelve-query gates retain
// their exact timings. The nine-query comparison adds offered load, not readers.
func volumeTrafficSchedule(options volumeQualification) (count, spacing int) {
	if options.nineReadLoad {
		if !options.layoutLoad {
			panic("nine-read schedule requires layout oracles")
		}
		return 3, 4
	}
	if options.layoutLoad {
		return 2, 6
	}
	return 4, 2
}

type volumeReplayHTTPError struct {
	status int
	body   []byte
}

func (e *volumeReplayHTTPError) Error() string {
	return fmt.Sprintf("replay HTTP %d body=%s", e.status, e.body)
}

func volumeReplayTimeout(err error) bool {
	var httpErr *volumeReplayHTTPError
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &httpErr) && httpErr.status == http.StatusGatewayTimeout)
}

func volumeReplay(ctx context.Context, endpoint string, wire []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, "POST", endpoint+"/v2/collections/exhibitions/queries/snapshots/execute", strings.NewReader(string(wire)))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer primary")
	r.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 || len(b) > 2<<20 {
		return nil, &volumeReplayHTTPError{resp.StatusCode, b}
	}
	return b, nil
}
