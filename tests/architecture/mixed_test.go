package architecture

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

//go:embed mixed_profile.json
var mixedProfileJSON []byte

//go:embed mixed_pressure_profile.json
var mixedPressureProfileJSON []byte

type mixedProfile struct {
	Name         string `json:"name"`
	Assets       int    `json:"assets_per_tenant"`
	Workers      []int  `json:"workers"`
	Rounds       int    `json:"mutation_batches"`
	Batch        int    `json:"mutation_batch_size"`
	QPS          int    `json:"query_requests_per_second"`
	Queue        int    `json:"query_queue_size"`
	Seconds      int    `json:"minimum_run_seconds"`
	QueryTimeout int    `json:"query_timeout_seconds"`
	RunTimeout   int    `json:"run_timeout_seconds"`
}

type mixedPackage struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}
type mixedOwner struct {
	Account string `json:"account"`
	ID      string `json:"id"`
}
type mixedDocument struct {
	Kind       string          `json:"kind"`
	Owner      mixedOwner      `json:"owner"`
	Account    string          `json:"account,omitempty"`
	SourceID   string          `json:"source_id,omitempty"`
	Packages   []mixedPackage  `json:"packages"`
	Optional   json.RawMessage `json:"optional,omitempty"`
	Generation int             `json:"generation"`
}

func assetID(i int) string                { return fmt.Sprintf("asset-%06d", i) }
func principalID(owner mixedOwner) string { return "principal-" + owner.Account + "-" + owner.ID }
func mixedAsset(i, generation int) mixedDocument {
	d := mixedDocument{Kind: "asset", Owner: mixedOwner{fmt.Sprint(i % 2), fmt.Sprint(i % 8)}, Generation: generation}
	switch (i + generation) % 4 {
	case 0:
		d.Packages = []mixedPackage{{"editor", "8"}, {"editor", "8"}} // duplicate elements: one record
	case 1:
		d.Packages = []mixedPackage{{"editor", "7"}, {"other", "8"}} // wrong-element trap
	case 2:
		d.Packages = []mixedPackage{}
	case 3:
		d.Packages = []mixedPackage{{"editor", "8"}}
	}
	switch i % 4 {
	case 1:
		d.Optional = json.RawMessage(`null`)
	case 2:
		d.Optional = json.RawMessage(`"active"`)
	case 3:
		d.Optional = json.RawMessage(`true`)
	}
	return d
}
func mixedInput(id string, d mixedDocument) records.Input {
	b, err := json.Marshal(d)
	if err != nil {
		panic(err)
	} // Only fixed, locally generated JSON values.
	return records.Input{RecordID: id, Data: b}
}

type mixedAnswer struct {
	IDs, Links    []string
	Missing, Null int
}

// Independent Go oracle: no SQL evaluation, catalog statistics, or model output.
// Relationships require BOTH account and source ID. Low-cardinality values are
// not inferred joins. These are declared semantics for this qualification fixture.
func mixedOracle(docs map[string]mixedDocument) mixedAnswer {
	a := mixedAnswer{IDs: []string{}, Links: []string{}}
	principals := map[mixedOwner][]string{}
	for id, d := range docs {
		if d.Kind == "principal" {
			key := mixedOwner{d.Account, d.SourceID}
			principals[key] = append(principals[key], id)
		}
	}
	for id, d := range docs {
		if d.Kind != "asset" {
			continue
		}
		if len(d.Optional) == 0 {
			a.Missing++
		} else if string(d.Optional) == "null" {
			a.Null++
		}
		matched := false
		for _, p := range d.Packages {
			if p.Name == "editor" && p.Version == "8" {
				matched = true
			}
		}
		if !matched {
			continue
		}
		a.IDs = append(a.IDs, id)
		for _, pid := range principals[d.Owner] {
			a.Links = append(a.Links, id+"="+pid)
		}
	}
	sort.Strings(a.IDs)
	sort.Strings(a.Links)
	return a
}

// A single statement binds the result and its publication prefix to one snapshot.
// Never use a Go mutex shared with ingestion/publication to obtain consistency.
const mixedQuery = `WITH live AS MATERIALIZED (
 SELECT id,data::JSON AS doc FROM lake.current_records WHERE tenant=? AND NOT deleted
), matched AS MATERIALIZED (
 SELECT id,doc FROM live WHERE json_extract_string(doc,'$.kind')='asset' AND EXISTS (
  SELECT 1 FROM json_each(doc,'$.packages') e
  WHERE json_extract_string(e.value,'$.name')='editor' AND json_extract_string(e.value,'$.version')='8'
 )
), links AS (
 SELECT m.id||'='||p.id AS link FROM matched m JOIN live p
 ON json_extract_string(m.doc,'$.owner.account')=json_extract_string(p.doc,'$.account')
 AND json_extract_string(m.doc,'$.owner.id')=json_extract_string(p.doc,'$.source_id')
 WHERE json_extract_string(p.doc,'$.kind')='principal'
)
SELECT (SELECT sequence FROM lake.write_progress WHERE tenant=?),
 coalesce((SELECT to_json(list(id ORDER BY id))::VARCHAR FROM matched),'[]'),
 coalesce((SELECT to_json(list(link ORDER BY link))::VARCHAR FROM links),'[]'),
 (SELECT count(*) FROM live WHERE json_extract_string(doc,'$.kind')='asset' AND NOT json_exists(doc,'$.optional')),
 (SELECT count(*) FROM live WHERE json_extract_string(doc,'$.kind')='asset' AND json_type(doc,'$.optional')='NULL')`

type mixedQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func checkMixed(ctx context.Context, db mixedQueryer, expected map[int64]mixedAnswer) (int64, error) {
	var seq int64
	var ids, links string
	var got mixedAnswer
	if err := db.QueryRowContext(ctx, mixedQuery, "a", "a").Scan(&seq, &ids, &links, &got.Missing, &got.Null); err != nil {
		return 0, err
	}
	if err := json.Unmarshal([]byte(ids), &got.IDs); err != nil {
		return seq, err
	}
	if err := json.Unmarshal([]byte(links), &got.Links); err != nil {
		return seq, err
	}
	want, ok := expected[seq]
	if !ok || !reflect.DeepEqual(got, want) {
		return seq, fmt.Errorf("incorrect answer at publication prefix %d: got %+v want %+v", seq, got, want)
	}
	return seq, nil
}

func TestMixedOracle(t *testing.T) {
	docs := map[string]mixedDocument{}
	for i := 0; i < 4; i++ {
		docs[assetID(i)] = mixedAsset(i, 0)
	}
	for _, account := range []string{"0", "1"} {
		for i := 0; i < 8; i++ {
			owner := mixedOwner{account, fmt.Sprint(i)}
			docs[principalID(owner)] = mixedDocument{Kind: "principal", Account: account, SourceID: owner.ID}
		}
	}
	a := mixedOracle(docs)
	if !reflect.DeepEqual(a.IDs, []string{assetID(0), assetID(3)}) || len(a.Links) != 2 || a.Missing != 1 || a.Null != 1 {
		t.Fatalf("bad oracle: %+v", a)
	}
	for _, raw := range [][]byte{mixedProfileJSON, mixedPressureProfileJSON} {
		if _, err := parseMixedProfile(raw); err != nil {
			t.Fatal(err)
		}
	}
}

func parseMixedProfile(raw []byte) (mixedProfile, error) {
	var p mixedProfile
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, err
	}
	if p.Name == "" || p.Assets < 64 || p.Assets > 100000 || p.Batch < 1 || p.Batch > p.Assets || p.Batch > records.MaxBatch || p.Rounds < 3 || p.Rounds > 1000 || p.QPS < 1 || p.QPS > 10000 || p.Queue < 1 || p.Queue > 10000 || p.Seconds < 1 || p.Seconds > 300 || p.QueryTimeout < 1 || p.QueryTimeout > 30 || p.RunTimeout < p.Seconds || p.RunTimeout > 600 || len(p.Workers) == 0 || len(p.Workers) > 8 {
		return p, errors.New("invalid mixed profile")
	}
	for _, n := range p.Workers {
		if n < 1 || n > 8 {
			return p, errors.New("invalid worker count")
		}
	}
	return p, nil
}

type mixedResult struct {
	Profile            string  `json:"profile"`
	Workers            int     `json:"workers"`
	AssetsPerTenant    int     `json:"assets_per_tenant"`
	Offered            int     `json:"queries_offered"`
	Completed          int     `json:"queries_completed"`
	Rejected           int     `json:"queries_rejected_queue_full"`
	Failed             int     `json:"queries_failed"`
	ElapsedMS          int64   `json:"elapsed_ms"`
	QueryP50MS         float64 `json:"query_end_to_end_p50_ms"`
	QueryP95MS         float64 `json:"query_end_to_end_p95_ms"`
	QueryP99MS         float64 `json:"query_end_to_end_p99_ms"`
	WriteP95MS         float64 `json:"write_ack_p95_ms"`
	PublishP95MS       float64 `json:"publication_wait_p95_ms"`
	InitialToken       int64   `json:"initial_token"`
	FinalToken         int64   `json:"final_token"`
	PrefixesSeen       []int64 `json:"prefixes_seen"`
	AuthorityBytes     int64   `json:"authority_relation_bytes"`
	LakeMetadataBytes  int64   `json:"lake_metadata_relation_bytes"`
	DataFiles          int64   `json:"registered_data_files"`
	DeleteFiles        int64   `json:"registered_delete_files"`
	FileBytes          int64   `json:"registered_file_bytes_including_history"`
	SubmittedJSONBytes int64   `json:"submitted_json_bytes_including_replacements"`
	WriteSamples       int     `json:"write_samples"`
}

func percentile(v []time.Duration, p float64) float64 {
	if len(v) == 0 {
		return 0
	}
	v = append([]time.Duration(nil), v...)
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	i := int(math.Ceil(float64(len(v))*p)) - 1
	if i < 0 {
		i = 0
	}
	return float64(v[i]) / float64(time.Millisecond)
}

func TestMixedWorkload(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_MIXED_LOAD") != "1" {
		t.Skip("opt-in isolated mixed-load qualification")
	}
	raw := mixedProfileJSON
	switch os.Getenv("PROBE_MIXED_PROFILE") {
	case "", "smoke":
	case "pressure":
		raw = mixedPressureProfileJSON
	default:
		t.Fatal("unknown mixed profile")
	}
	p, err := parseMixedProfile(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, workers := range p.Workers {
		t.Run(fmt.Sprint(workers), func(t *testing.T) { runMixed(t, p, workers) })
	}
}

func runMixed(t *testing.T, p mixedProfile, n int) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(p.RunTimeout)*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	docs := map[string]mixedDocument{}
	var seed []records.Input
	for _, account := range []string{"0", "1"} {
		for i := 0; i < 8; i++ {
			owner := mixedOwner{account, fmt.Sprint(i)}
			d := mixedDocument{Kind: "principal", Account: account, SourceID: owner.ID}
			docs[principalID(owner)] = d
			seed = append(seed, mixedInput(principalID(owner), d))
		}
	}
	for i := 0; i < p.Assets; i++ {
		id := assetID(i)
		d := mixedAsset(i, 0)
		docs[id] = d
		seed = append(seed, mixedInput(id, d))
	}
	w := supervisor(t, ctx, f)
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := startSupervisor(workerCtx, w)
	defer func() {
		stopWorker()
		if err := <-workerDone; !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("supervisor: %v", err)
		}
	}()
	var initial int64
	var submittedJSON int64
	for _, tenant := range []string{"a", "b"} {
		for start := 0; start < len(seed); start += 128 {
			end := start + 128
			if end > len(seed) {
				end = len(seed)
			}
			r := mustWrite(t, ctx, f.s, tenant, seed[start:end], false, fmt.Sprint(start))
			for _, in := range seed[start:end] {
				submittedJSON += int64(len(in.Data))
			}
			if _, err := f.s.WaitPublished(ctx, tenant, r.Token); err != nil {
				t.Fatal(err)
			}
			if tenant == "a" {
				initial = r.Token
			}
		}
	}
	expected := map[int64]mixedAnswer{initial: mixedOracle(docs)}
	mutations := make([][]records.Input, p.Rounds)
	for round := 0; round < p.Rounds; round++ {
		for i := 0; i < p.Batch; i++ {
			id := assetID(i)
			if round == 1 {
				mutations[round] = append(mutations[round], records.Input{RecordID: id})
				delete(docs, id)
			} else {
				d := mixedAsset(i, round+1)
				docs[id] = d
				mutations[round] = append(mutations[round], mixedInput(id, d))
			}
		}
		expected[initial+int64(round)+1] = mixedOracle(docs)
	}
	// Pinned follow-up remains on the old snapshot during delete/replacement. No
	// expiry/GC is enabled; this is not yet a production reader-lease protocol.
	pinnedDB := openLake(t, ctx, f.binding, false)
	pinned, err := pinnedDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Rollback()
	if seq, err := checkMixed(ctx, pinned, expected); err != nil || seq != initial {
		t.Fatal(seq, err)
	}
	readers := make([]*sql.DB, n)
	for i := range readers {
		readers[i] = openLake(t, ctx, f.binding, false)
		if _, err := checkMixed(ctx, readers[i], expected); err != nil {
			t.Fatal(err)
		}
	}
	jobs := make(chan time.Time, p.Queue)
	stopOffer := make(chan struct{})
	offerDone := make(chan struct{})
	result := mixedResult{Profile: p.Name, Workers: n, AssetsPerTenant: p.Assets, InitialToken: initial, FinalToken: initial + int64(p.Rounds)}
	start := time.Now()
	go func() {
		defer close(offerDone)
		defer close(jobs)
		period := time.Second / time.Duration(p.QPS)
		tick := time.NewTicker(period)
		defer tick.Stop()
		next := start.Add(period)
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopOffer:
				return
			case now := <-tick.C:
				// Account for missed tick intervals as offered work too. Do not hide
				// overload by making the generator wait for query completions.
				for !next.After(now) {
					result.Offered++
					select {
					case jobs <- next:
					default:
						result.Rejected++
					}
					next = next.Add(period)
				}
			}
		}
	}()
	var mu sync.Mutex
	var durations []time.Duration
	seen := map[int64]bool{}
	var firstErr error
	var readersDone sync.WaitGroup
	for _, db := range readers {
		readersDone.Add(1)
		go func(db *sql.DB) {
			defer readersDone.Done()
			for submitted := range jobs {
				queryCtx, stop := context.WithDeadline(ctx, submitted.Add(time.Duration(p.QueryTimeout)*time.Second))
				seq, err := checkMixed(queryCtx, db, expected)
				stop()
				mu.Lock()
				if err != nil {
					result.Failed++
					if firstErr == nil {
						firstErr = err
					}
				} else {
					result.Completed++
					durations = append(durations, time.Since(submitted))
					seen[seq] = true
				}
				mu.Unlock()
			}
		}(db)
	}
	// Ensure no goroutine survives an early assertion/timeout.
	defer func() {
		select {
		case <-stopOffer:
		default:
			close(stopOffer)
		}
		<-offerDone
		readersDone.Wait()
	}()
	var writes, published []time.Duration
	for round, batch := range mutations {
		op := time.Now()
		receipt := mustWrite(t, ctx, f.s, "a", batch, round == 1, fmt.Sprintf("round-%d", round))
		writes = append(writes, time.Since(op))
		for _, in := range batch {
			submittedJSON += int64(len(in.Data))
		}
		if receipt.Token != initial+int64(round)+1 {
			t.Fatalf("unexpected token %d", receipt.Token)
		}
		op = time.Now()
		if _, err := f.s.WaitPublished(ctx, "a", receipt.Token); err != nil {
			t.Fatal(err)
		}
		published = append(published, time.Since(op))
	}
	if left := time.Duration(p.Seconds)*time.Second - time.Since(start); left > 0 {
		timer := time.NewTimer(left)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal(ctx.Err())
		}
	}
	close(stopOffer)
	<-offerDone
	readersDone.Wait()
	result.ElapsedMS = time.Since(start).Milliseconds()
	result.QueryP50MS = percentile(durations, .50)
	result.QueryP95MS = percentile(durations, .95)
	result.QueryP99MS = percentile(durations, .99)
	result.WriteP95MS = percentile(writes, .95)
	result.PublishP95MS = percentile(published, .95)
	result.WriteSamples = len(writes)
	result.SubmittedJSONBytes = submittedJSON
	for seq := range seen {
		result.PrefixesSeen = append(result.PrefixesSeen, seq)
	}
	sort.Slice(result.PrefixesSeen, func(i, j int) bool { return result.PrefixesSeen[i] < result.PrefixesSeen[j] })
	if err := postgres(t).QueryRowContext(ctx, `SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='r'`, f.ns).Scan(&result.AuthorityBytes); err != nil {
		t.Fatal(err)
	}
	if err := postgres(t).QueryRowContext(ctx, `SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='r'`, f.binding).Scan(&result.LakeMetadataBytes); err != nil {
		t.Fatal(err)
	}
	// Internal metadata is deliberately tied to the pinned qualification image.
	// This is catalog-registered file size, not a bucket inventory or WAL/RSS.
	if err := postgres(t).QueryRowContext(ctx, `SELECT (SELECT count(*) FROM `+f.binding+`.ducklake_data_file),(SELECT count(*) FROM `+f.binding+`.ducklake_delete_file),(SELECT coalesce(sum(file_size_bytes),0) FROM (SELECT file_size_bytes FROM `+f.binding+`.ducklake_data_file UNION ALL SELECT file_size_bytes FROM `+f.binding+`.ducklake_delete_file) f)`).Scan(&result.DataFiles, &result.DeleteFiles, &result.FileBytes); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(result)
	t.Logf("MIXED_RESULT %s", b)
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	if result.Completed == 0 || result.Offered != result.Completed+result.Rejected+result.Failed {
		t.Fatalf("bad offered-work accounting: %+v", result)
	}
	if len(seen) < 2 {
		t.Fatal("queries did not observe changing publication prefixes")
	}
	if seq, err := checkMixed(ctx, pinned, expected); err != nil || seq != initial {
		t.Fatalf("follow-up snapshot changed: %d %v", seq, err)
	}
	if seq, err := checkMixed(ctx, readers[0], expected); err != nil || seq != result.FinalToken {
		t.Fatalf("fresh query did not include final write: %d %v", seq, err)
	}
}
