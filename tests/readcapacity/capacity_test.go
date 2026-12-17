// Package readcapacity exercises real, independently resource-limited API hosts.
// It never seeds database tables or substitutes SQL for the production compiler.
package readcapacity

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/tests/capacitymetrics"
)

const token = "trino-application-local-test-token"

type client struct {
	base    string
	ctx     context.Context
	growth  bool
	observe func(string, string, time.Duration)
}

func (c client) call(method, path string, body any, op string, target any) error {
	if c.observe != nil {
		began := time.Now()
		defer func() { c.observe(method, path, time.Since(began)) }()
	}
	var b []byte
	var err error
	if raw, ok := body.(string); ok {
		b = []byte(raw)
	} else if body != nil {
		b, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	r, err := http.NewRequestWithContext(c.ctx, method, c.base+"/v2/"+path, strings.NewReader(string(b)))
	if err != nil {
		return err
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	if op != "" {
		r.Header.Set("Idempotency-Key", op)
	}
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err = io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: HTTP %d %s", method, path, resp.StatusCode, b)
	}
	if target != nil {
		return json.Unmarshal(b, target)
	}
	return nil
}
func (c client) write(col, id, raw string) (collectionapi.After, error) {
	path := "collections/" + col + "/records/" + id
	var op struct {
		ID string `json:"operation_id"`
	}
	if err := c.call("POST", path+"/operations", nil, "", &op); err != nil {
		return collectionapi.After{}, err
	}
	if op.ID == "" {
		return collectionapi.After{}, fmt.Errorf("empty operation")
	}
	method := "PUT"
	if raw == "" {
		method = "DELETE"
	}
	var receipt collectionapi.Receipt
	err := c.call(method, path, raw, op.ID, &receipt)
	if err == nil && (receipt.Revision < 1 || receipt.OperationID != op.ID) {
		err = fmt.Errorf("invalid receipt")
	}
	return collectionapi.After{RecordID: id, OperationID: op.ID}, err
}

type corpus map[string]map[string]string

func capacityBatch(batch int) []struct{ col, id, raw string } {
	return []struct{ col, id, raw string }{
		{"items", fmt.Sprintf("i%03d", batch), item(batch, 1000+batch)},
		{"items", fmt.Sprintf("new%d", batch), item(256+batch, 2000+batch)},
		{"items", fmt.Sprintf("i%03d", 240+batch), ""},
		{"owners", fmt.Sprintf("o%02d", batch), fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"g%d"}`, batch, batch%2, (batch+1)%8)},
		{"groups", fmt.Sprintf("g%d", batch), fmt.Sprintf(`{"code":"g%d","active":%t}`, batch, batch%2 != 0)},
	}
}

func fixture() corpus {
	d := corpus{"items": {}, "owners": {}, "groups": {}}
	for i := 0; i < 256; i++ {
		d["items"][fmt.Sprintf("i%03d", i)] = item(i, i+1)
	}
	for i := 0; i < 32; i++ {
		d["owners"][fmt.Sprintf("o%02d", i)] = fmt.Sprintf(`{"id":"u%d","realm":"r%d","team":"g%d"}`, i, i%2, i%8)
	}
	for i := 0; i < 8; i++ {
		d["groups"][fmt.Sprintf("g%d", i)] = fmt.Sprintf(`{"code":"g%d","active":%t}`, i, i%2 == 0)
	}
	return d
}
func item(i, cost int) string {
	return fmt.Sprintf(`{ "label":"bucket%d", "cost":%d, "links":[{"principal":"u%d","realm":"r%d","enabled":true},{"principal":"u%d","realm":"wrong","enabled":true},{"principal":"u%d","realm":"r%d","enabled":true}] }`, i%4, cost, i%32, i%2, i%32, i%32, i%2)
}

// Independent JSON traversal: duplicate array witnesses must not duplicate parents,
// and a wrong realm cannot borrow another element's key or predicate.
func expected(d corpus) (map[string]string, int64) {
	active := map[string]bool{}
	for _, raw := range d["groups"] {
		var g struct {
			Code   string
			Active bool
		}
		_ = json.Unmarshal([]byte(raw), &g)
		active[g.Code] = g.Active
	}
	owners := map[string]bool{}
	for _, raw := range d["owners"] {
		var o struct{ ID, Realm, Team string }
		_ = json.Unmarshal([]byte(raw), &o)
		if active[o.Team] {
			owners[o.ID+"\x00"+o.Realm] = true
		}
	}
	out := map[string]string{}
	var sum int64
	for id, raw := range d["items"] {
		var x struct {
			Cost  int64
			Links []struct {
				Principal, Realm string
				Enabled          bool
			}
		}
		_ = json.Unmarshal([]byte(raw), &x)
		for _, l := range x.Links {
			if l.Enabled && owners[l.Principal+"\x00"+l.Realm] {
				out[id] = raw
				sum += x.Cost
				break
			}
		}
	}
	return out, sum
}

type cut struct {
	Q               collectionapi.Query
	Token           string
	Raw             map[string]string
	Sum             int64
	Sources         []collectionapi.CollectionVersion
	SelectedRaw     map[string]string
	RecordPredicate *queryspec.Predicate
	ExpiresAt       time.Time
}

func check(r collectionapi.Result, c cut, mode string) error {
	if len(c.Sources) > 0 && !reflect.DeepEqual(r.Collections, c.Sources) {
		return fmt.Errorf("retained source identity changed")
	}
	wantRaw := c.Raw
	if mode == "records" && c.SelectedRaw != nil {
		wantRaw = c.SelectedRaw
	}
	if !r.Complete || r.Count != int64(len(wantRaw)) {
		return fmt.Errorf("count/completeness got=%d/%t want=%d", r.Count, r.Complete, len(wantRaw))
	}
	if mode == "sum" {
		if r.Sum == nil || *r.Sum != fmt.Sprint(c.Sum) {
			return fmt.Errorf("sum mismatch want=%d got=%v", c.Sum, r.Sum)
		}
	} else {
		got := map[string]string{}
		for _, record := range r.Records {
			if _, ok := got[record.ID]; ok {
				return fmt.Errorf("duplicate result")
			}
			got[record.ID] = record.Raw
		}
		if !reflect.DeepEqual(got, wantRaw) {
			return fmt.Errorf("raw identity/bytes mismatch")
		}
	}
	return nil
}
func (c client) schema(col string, after []collectionapi.After, n int) (collectionapi.Schema, map[string]string, error) {
	return c.schemaMatching(col, after, func(s collectionapi.Schema) bool { return s.RecordsSeen == int64(n) })
}

func (c client) schemaMatching(col string, after []collectionapi.After, match func(collectionapi.Schema) bool) (collectionapi.Schema, map[string]string, error) {
	var last error
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var s collectionapi.Schema
		last = c.call("POST", "collections/"+col+"/schema", map[string]any{"after": after}, "", &s)
		if last == nil && s.Complete && s.State == "ready" && match(s) {
			var p collectionapi.FieldPage
			last = c.call("POST", "collections/"+col+"/fields/search", collectionapi.FieldSearch{Generation: s.Generation, Limit: 64}, "", &p)
			if last == nil && p.CoverageComplete && p.NextPath == "" {
				ids := map[string]string{}
				for _, f := range p.Fields {
					ids[f.Path] = f.ID
				}
				return s, ids, nil
			}
		}
		select {
		case <-c.ctx.Done():
			return s, nil, c.ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return collectionapi.Schema{}, nil, fmt.Errorf("schema deadline for %s: %v", col, last)
}
func (c client) prepareCut(d corpus, after map[string][]collectionapi.After, relations []collectionapi.RelationshipVersion) (cut, error) {
	var q collectionapi.Query
	fields := map[string]map[string]string{}
	for _, col := range []string{"items", "owners", "groups"} {
		s, f, e := c.schema(col, after[col], len(d[col]))
		if e != nil {
			return cut{}, e
		}
		q.Collections = append(q.Collections, collectionapi.CollectionVersion{Collection: col, Generation: s.Generation, After: after[col]})
		fields[col] = f
	}
	if relations == nil {
		ep := func(col string) schemacatalog.RelationEndpoint {
			for _, v := range q.Collections {
				if v.Collection == col {
					return schemacatalog.RelationEndpoint{Collection: col, Generation: v.Generation}
				}
			}
			panic(col)
		}
		defs := []schemacatalog.RelationDefinition{
			{Left: ep("items"), Right: ep("owners"), KeyMode: schemacatalog.ElementTupleV1, Pairs: []schemacatalog.RelationPair{{Left: fields["items"][`$["links"][]["principal"]`], Right: fields["owners"][`$["id"]`], Type: "string"}, {Left: fields["items"][`$["links"][]["realm"]`], Right: fields["owners"][`$["realm"]`], Type: "string"}}},
			{Left: ep("owners"), Right: ep("groups"), Pairs: []schemacatalog.RelationPair{{Left: fields["owners"][`$["team"]`], Right: fields["groups"][`$["code"]`], Type: "string"}}},
		}
		for i, id := range []string{"ownership", "membership"} {
			var r schemacatalog.DeclaredRelation
			if e := c.call("PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: defs[i]}, "", &r); e != nil {
				return cut{}, e
			}
			if e := c.call("POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: r.Revision}, "", &r); e != nil {
				return cut{}, e
			}
			relations = append(relations, collectionapi.RelationshipVersion{ID: id, Revision: r.Revision})
		}
	}
	q.Relationships = relations
	q.Limits = queryspec.Limits{Rows: 512, Bytes: 1 << 20}
	q.Plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "items", Output: "items", Mode: "sum", SumField: fields["items"][`$["cost"]`], Relations: []string{"ownership", "membership"}, Predicates: []queryspec.Predicate{{Side: "items", Field: fields["items"][`$["links"][]["enabled"]`], Op: "eq", Value: json.RawMessage(`true`)}, {Side: "groups", Field: fields["groups"][`$["active"]`], Op: "eq", Value: json.RawMessage(`true`)}}}
	raw, sum := expected(d)
	out := cut{Q: q, Raw: raw, Sum: sum}
	if c.growth {
		out.SelectedRaw = selectedRecords(raw)
		out.RecordPredicate = &queryspec.Predicate{Side: "items", Field: fields["items"][`$["label"]`], Op: "eq", Value: json.RawMessage(`"bucket0"`)}
	}
	return out, nil
}

func (c client) capture(d corpus, after map[string][]collectionapi.After, relations []collectionapi.RelationshipVersion) (cut, error) {
	out, err := c.prepareCut(d, after, relations)
	if err != nil {
		return cut{}, err
	}
	deadline := time.Now().Add(30 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		var r collectionapi.Result
		last = c.call("POST", "collections/items/queries/snapshots/start", out.Q, "", &r)
		if last == nil {
			if r.Snapshot == nil {
				return cut{}, fmt.Errorf("missing snapshot")
			}
			out.Token = r.Snapshot.Token
			out.ExpiresAt = r.Snapshot.ExpiresAt
			out.Sources = r.Collections
			if e := check(r, out, "sum"); e != nil {
				return cut{}, e
			}
			return out, nil
		}
		select {
		case <-c.ctx.Done():
			return cut{}, c.ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return cut{}, fmt.Errorf("snapshot readiness deadline: %w", last)
}

type queryObservation struct {
	Reader               int
	Mode                 string
	StartedMS, LatencyMS int64
	Exact                bool
	WrongAnswer          bool
	Error                string     `json:",omitempty"`
	FailedAtUTC          *time.Time `json:",omitempty"`
	SnapshotExpiresAtUTC *time.Time `json:",omitempty"`
}
type batchObservation struct {
	SchemaReadyMS             int64 `json:",omitempty"`
	CurrentQueryMS            int64 `json:",omitempty"`
	CaptureReader             int   `json:",omitempty"`
	CaptureStartMS            int64 `json:",omitempty"`
	ReplayMS                  int64 `json:",omitempty"`
	IssueMS, AckMS, AnswersMS int64
	PinnedRecords             int
	Batch                     int
	ScheduledMS               int64
	Admitted                  int
	Visible                   bool
	VisibilityMS              int64
	Error                     string `json:",omitempty"`
	Sources                   []collectionapi.CollectionVersion
	ExpectedCount             int
	ExpectedSum               int64
}
type armReport struct {
	Sustained                  bool                 `json:",omitempty"`
	QueueSamples               []backlogObservation `json:",omitempty"`
	FirstWrongAnswer           *failureWitness      `json:",omitempty"`
	CorpusMultiplier           int
	SeedRecords                int
	SeedAdmitted               int
	SeedJSONBytes              int64
	SetupCost, MeasurementCost *capacitymetrics.Report `json:",omitempty"`
	Readers                    int
	SetupError                 string `json:",omitempty"`
	SetupSeconds               float64
	SetupRequests              map[string]requestCost `json:",omitempty"`
	Queries                    []queryObservation
	Batches                    []batchObservation
	ExactQPS                   float64
	SuccessFraction            float64
	P95MS                      int64
	Pass                       bool
	CostBefore, CostAfter      map[string]string
	Backlog                    []backlogObservation
	SetupBacklog               []backlogObservation `json:",omitempty"`
	Drained                    bool
	LoadError                  string `json:",omitempty"`
}

// Constant-space request attribution. Observations include failed requests;
// they do not alter the frozen workload, retry behavior or acceptance gates.
type requestCost struct {
	Calls        int
	TotalSeconds float64
	MaxSeconds   float64
}

type backlogObservation struct {
	AtMS                                      int64
	Schema, Fields, Typed, Counts, Membership int64
	Error                                     string `json:",omitempty"`
}

func observeBacklog(ctx context.Context, start time.Time) backlogObservation {
	return observeNamespaceBacklog(ctx, start, "trino_application")
}

func observeNamespaceBacklog(ctx context.Context, start time.Time, namespace string) backlogObservation {
	o := backlogObservation{AtMS: time.Since(start).Milliseconds()}
	db, e := sql.Open("pgx", "postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable")
	if e != nil {
		o.Error = e.Error()
		return o
	}
	defer db.Close()
	return queryBacklog(ctx, db, o, namespace)
}

func queryBacklog(ctx context.Context, db *sql.DB, o backlogObservation, namespace string) backlogObservation {
	query := `SELECT
 (SELECT count(*) FROM lake_admission.schema_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace=$2 AND c.tenant=$1 AND requested>completed),
 (SELECT count(*) FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace=$2 AND c.tenant=$1 AND requested>completed),
 (SELECT count(*) FROM lake_admission.projection_artifact_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace=$2 AND c.tenant=$1 AND requested>completed),
 (SELECT count(*) FROM lake_admission.count_summary_projection_work WHERE namespace=$2 AND tenant=$1 AND requested>completed),
 (SELECT count(*) FROM lake_admission.membership_projection_work WHERE namespace=$2 AND tenant=$1 AND requested>completed)`
	bounded, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	e := db.QueryRowContext(bounded, query, os.Getenv("CAPACITY_TENANT"), namespace).Scan(&o.Schema, &o.Fields, &o.Typed, &o.Counts, &o.Membership)
	if e != nil {
		o.Error = e.Error()
	}
	return o
}
func (b backlogObservation) empty() bool {
	return b.Error == "" && b.Schema+b.Fields+b.Typed+b.Counts+b.Membership == 0
}

func docker(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, e := exec.CommandContext(ctx, "docker", append([]string{"--context", "colima-json-capacity"}, args...)...).CombinedOutput()
	return string(out), e
}
func costs() map[string]string {
	out := map[string]string{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	names := []string{"capacity-writer", "capacity-reader1", "capacity-reader2", "json-storage-count-stream-test-control-1", "json-storage-count-stream-test-objects-1", "json-storage-count-stream-test-catalog-1", "json-storage-count-stream-test-trino-1", "json-storage-count-stream-test-trino-worker-1", "json-storage-count-stream-test-trino-worker-2"}
	for _, n := range names {
		wg.Add(1)
		go func(n string) {
			defer wg.Done()
			v, e := docker("exec", n, "sh", "-c", "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.swap.current")
			if e != nil {
				v = "unavailable: " + v
			}
			mu.Lock()
			out[n] = v
			mu.Unlock()
		}(n)
	}
	wg.Wait()
	// Public metrics on this synthetic local fixture only; never copy environment
	// variables or arbitrary container inspect output into an evidence report.
	resp, err := (&http.Client{Timeout: 4 * time.Second}).Get("http://127.0.0.1:19000/minio/v2/metrics/cluster")
	if err != nil {
		out["bucket_counters"] = "unavailable: " + err.Error()
	} else {
		defer resp.Body.Close()
		wire, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		var counters []string
		for _, line := range strings.Split(string(wire), "\n") {
			if strings.HasPrefix(line, "minio_s3_") {
				counters = append(counters, line)
			}
		}
		out["bucket_counters"] = strings.Join(counters, "\n")
	}
	tenant := os.Getenv("CAPACITY_TENANT")
	if tenant != "" && strings.Trim(tenant, "abcdefghijklmnopqrstuvwxyz0123456789_") == "" {
		query := `SELECT 'schema', count(*) FROM lake_admission.schema_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace='trino_application' AND c.tenant='` + tenant + `' AND requested>completed UNION ALL SELECT 'fields', count(*) FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace='trino_application' AND c.tenant='` + tenant + `' AND requested>completed UNION ALL SELECT 'typed', count(*) FROM lake_admission.projection_artifact_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace='trino_application' AND c.tenant='` + tenant + `' AND requested>completed UNION ALL SELECT 'count',count(*) FROM lake_admission.count_summary_projection_work WHERE namespace='trino_application' AND tenant='` + tenant + `' AND requested>completed UNION ALL SELECT 'membership',count(*) FROM lake_admission.membership_projection_work WHERE namespace='trino_application' AND tenant='` + tenant + `' AND requested>completed`
		v, e := docker("exec", "json-storage-count-stream-test-control-1", "psql", "-U", "lake", "-d", "lake_control", "-Atc", query)
		if e != nil {
			v = "unavailable: " + v
		}
		out["pending_derivation_collections"] = v
	}
	return out
}
func runArm(t *testing.T, n int) (r armReport) {
	return runConfiguredArm(t, n, 0)
}

func runConfiguredArm(t *testing.T, n, growth int) (r armReport) {
	return runConfiguredArmWithLoad(t, n, growth, nil)
}

// Optional qualification load shares the real API measurement window and cost
// ledger. Existing capacity/growth protocols pass nil and retain their workload.
type capacityLoad struct {
	Live         *liveSuite
	SetupTimeout time.Duration
	Names        []string
	Ready        func(context.Context) error
	Start        func(context.Context, time.Time) error
	Finish       func() error
}

func runConfiguredArmWithLoad(t *testing.T, n, growth int, load *capacityLoad) (r armReport) {
	r = armReport{Readers: n, CorpusMultiplier: growth}
	began := time.Now()
	defer func() {
		if r.SetupSeconds == 0 {
			r.SetupSeconds = time.Since(began).Seconds()
		}
	}()
	setupLimit := 5 * time.Minute
	if growth > 0 {
		setupLimit = 15 * time.Minute
	}
	if load != nil && load.SetupTimeout > 0 {
		setupLimit = load.SetupTimeout
	}
	var live *liveSuite
	var extraDrain time.Duration
	backlog := observeBacklog
	if load != nil && load.Live != nil {
		live = load.Live
		extraDrain = time.Minute
		r.Sustained = live.sustained
		backlog = func(ctx context.Context, start time.Time) backlogObservation {
			return observeNamespaceBacklog(ctx, start, os.Getenv("CAPACITY_TENANT"))
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), setupLimit+time.Minute+r.window()+extraDrain)
	defer cancel()
	setupCtx, stopSetup := context.WithTimeout(ctx, setupLimit)
	defer stopSetup()
	writer := client{base: "http://127.0.0.1:19093", ctx: setupCtx, growth: growth > 0}
	if growth > 0 {
		r.SetupRequests = map[string]requestCost{}
		writer.observe = func(method, path string, elapsed time.Duration) {
			kind := method
			if strings.HasSuffix(path, "/operations") {
				kind = "operation_token"
			} else if strings.HasSuffix(path, "/schema") {
				kind = "schema_visibility"
			}
			cost := r.SetupRequests[kind]
			cost.Calls++
			cost.TotalSeconds += elapsed.Seconds()
			cost.MaxSeconds = max(cost.MaxSeconds, elapsed.Seconds())
			r.SetupRequests[kind] = cost
		}
	}
	data := fixture()
	names := accountingNames(n)
	if load != nil {
		names = append(names, load.Names...)
	}
	var finishSetupAccounting func()
	if growth > 0 {
		data = growthFixture(growth)
		accounting, err := capacitymetrics.StartNamed(ctx, "colima-json-capacity", names)
		if err != nil {
			r.SetupError = "setup accounting: " + err.Error()
			return r
		}
		defer func() {
			if accounting != nil {
				cost := accounting.Finish()
				r.SetupCost = &cost
			}
		}()
		// Finish setup accounting explicitly before the measurement window.
		finishSetupAccounting = func() {
			cost := accounting.Finish()
			r.SetupCost = &cost
			accounting = nil
		}
	}
	for _, records := range data {
		r.SeedRecords += len(records)
		for _, raw := range records {
			r.SeedJSONBytes += int64(len(raw))
		}
	}
	after := map[string][]collectionapi.After{}
	for _, col := range []string{"items", "owners", "groups"} {
		ids := make([]string, 0, len(data[col]))
		for id := range data[col] {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			a, e := writer.write(col, id, data[col][id])
			if e != nil {
				r.SetupError = e.Error()
				return r
			}
			after[col] = append(after[col], a)
			r.SeedAdmitted++
			if growth > 0 && r.SeedAdmitted%256 == 0 {
				t.Logf("seed admitted=%d/%d elapsed=%.1fs", r.SeedAdmitted, r.SeedRecords, time.Since(began).Seconds())
			}
			// HTTP visibility lists are bounded. Seal each full seed batch before
			// continuing; retain its last receipt for the final cut.
			if len(after[col]) == 64 {
				var s collectionapi.Schema
				deadline := time.Now().Add(30 * time.Second)
				for {
					e := writer.call("POST", "collections/"+col+"/schema", map[string]any{"after": after[col]}, "", &s)
					if e == nil && s.Complete && s.State == "ready" {
						break
					}
					if time.Now().After(deadline) {
						r.SetupError = fmt.Sprintf("seed batch publication: %v", e)
						return r
					}
					time.Sleep(250 * time.Millisecond)
				}
				after[col] = after[col][len(after[col])-1:]
			}
		}
		// All prior receipt batches were checked, and no competing writer exists.
		after[col] = after[col][len(after[col])-1:]
	}
	if live != nil {
		if err := live.seed(writer, growth); err != nil {
			r.SetupError = "live seed: " + err.Error()
			return r
		}
	}
	initial, e := writer.capture(data, after, nil)
	if e != nil {
		r.SetupError = e.Error()
		return r
	}
	// Start from drained derivation work rather than transferring setup debt to
	// the measurement. This does not wait on ingestion during ordinary reads.
	drainUntil := time.Now().Add(30 * time.Second)
	if live != nil {
		drainUntil, _ = setupCtx.Deadline()
	}
	for {
		b := backlog(setupCtx, began)
		r.SetupBacklog = append(r.SetupBacklog, b)
		if b.empty() {
			break
		}
		if time.Now().After(drainUntil) {
			r.SetupError = fmt.Sprintf("setup derivation did not drain: %+v", b)
			return r
		}
		time.Sleep(250 * time.Millisecond)
	}
	r.SetupSeconds = time.Since(began).Seconds()
	var mu sync.RWMutex
	current := initial
	active := new(sync.WaitGroup)
	tokens := []string{initial.Token}
	// Both independent reader processes must first replay the publisher's token.
	for i := 0; i < n; i++ {
		var answer collectionapi.Result
		c := client{base: fmt.Sprintf("http://127.0.0.1:%d", 19094+i), ctx: ctx}
		e = c.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": initial.Token, "query": initial.Q}, "", &answer)
		if e == nil {
			e = check(answer, initial, "sum")
		}
		if e != nil {
			r.SetupError = fmt.Sprintf("reader %d replay: %v", i, e)
			return r
		}
	}
	var measurement *capacitymetrics.Observation
	if load != nil {
		if err := load.Ready(ctx); err != nil {
			r.SetupError = "concurrent load readiness: " + err.Error()
			return r
		}
	}
	if growth > 0 {
		finishSetupAccounting()
		writer.observe = nil
		if !r.SetupCost.Valid {
			r.SetupError = "incomplete setup accounting: " + r.SetupCost.Error
			return r
		}
		measurement, e = capacitymetrics.StartNamed(ctx, "colima-json-capacity", names)
		if e != nil {
			r.SetupError = "measurement accounting: " + e.Error()
			return r
		}
	} else {
		r.CostBefore = costs()
	}
	start := time.Now()
	if load != nil {
		start = start.Add(2 * time.Second)
		if e := load.Start(ctx, start); e != nil {
			r.LoadError = e.Error()
			if measurement != nil {
				cost := measurement.Finish()
				r.MeasurementCost = &cost
			}
			return r
		}
	}
	end := start.Add(r.window())
	measuredCtx, stopMeasured := context.WithDeadline(ctx, end.Add(30*time.Second+extraDrain))
	defer stopMeasured()
	writer.ctx = measuredCtx
	r.Backlog = append(r.Backlog, backlog(measuredCtx, start))
	var wg sync.WaitGroup
	var resultsMu sync.Mutex
	var firstWrong sync.Once
	if live != nil {
		live.start = start
		if delay := time.Until(start); delay > 0 {
			time.Sleep(delay)
		}
		live.launch(measuredCtx, n, 0, live.inferred)
	}
	for reader := 0; reader < n; reader++ {
		for worker := 0; worker < 2; worker++ {
			wg.Add(1)
			go func(reader, worker int) {
				defer wg.Done()
				if delay := time.Until(start); delay > 0 {
					time.Sleep(delay)
				}
				c := client{base: fmt.Sprintf("http://127.0.0.1:%d", 19094+reader), ctx: measuredCtx}
				turn := worker
				for time.Now().Before(end) {
					mu.RLock()
					cut, readers := current, active
					if r.Sustained {
						readers.Add(1)
					}
					mu.RUnlock()
					q := cut.Q
					mode := "sum"
					if turn%2 == 1 {
						mode = "records"
						q.Plan.SumField = ""
						if cut.RecordPredicate != nil {
							q.Plan.Predicates = append(append([]queryspec.Predicate(nil), q.Plan.Predicates...), *cut.RecordPredicate)
						}
					}
					q.Plan.Mode = mode
					turn++
					began := time.Now()
					var answer collectionapi.Result
					e := c.call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": cut.Token, "query": q}, "", &answer)
					if r.Sustained {
						readers.Done()
					}
					wrong := false
					if e == nil {
						e = check(answer, cut, mode)
						wrong = e != nil
					}
					o := queryObservation{Reader: reader, Mode: mode, StartedMS: began.Sub(start).Milliseconds(), LatencyMS: time.Since(began).Milliseconds(), Exact: e == nil, WrongAnswer: wrong}
					if e != nil {
						o.Error = e.Error()
						now := time.Now().UTC()
						o.FailedAtUTC, o.SnapshotExpiresAtUTC = &now, &cut.ExpiresAt
					}
					if wrong {
						firstWrong.Do(func() { r.FirstWrongAnswer = retainFailureWitness(measuredCtx, cut, q, answer) })
					}
					resultsMu.Lock()
					r.Queries = append(r.Queries, o)
					resultsMu.Unlock()
				}
			}(reader, worker)
		}
	}
	if r.Sustained {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) && measuredCtx.Err() == nil {
				b := backlog(measuredCtx, start)
				r.QueueSamples = append(r.QueueSamples, b)
				time.Sleep(500 * time.Millisecond)
			}
		}()
		go func() {
			defer wg.Done()
			r.Batches = runSustainedGrowth(t, writer, n, start, live, data, initial, func(next cut) (*sync.WaitGroup, cut) {
				mu.Lock()
				defer mu.Unlock()
				readers, prior := active, current
				active, current = new(sync.WaitGroup), next
				tokens = []string{next.Token}
				return readers, prior
			})
		}()
	} else {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := 0; batch < 4; batch++ {
				scheduled := start.Add(time.Duration(batch) * 15 * time.Second)
				if delay := time.Until(scheduled); delay > 0 {
					time.Sleep(delay)
				}
				o := batchObservation{Batch: batch, ScheduledMS: int64(batch * 15000)}
				nextAfter := map[string][]collectionapi.After{}
				for _, op := range capacityBatch(batch) {
					a, e := writer.write(op.col, op.id, op.raw)
					if e != nil {
						o.Error = e.Error()
						break
					}
					o.Admitted++
					nextAfter[op.col] = append(nextAfter[op.col], a)
					if op.raw == "" {
						delete(data[op.col], op.id)
					} else {
						data[op.col][op.id] = op.raw
					}
				}
				if o.Error == "" {
					cut, e := writer.capture(data, nextAfter, initial.Q.Relationships)
					if e != nil {
						o.Error = e.Error()
					} else {
						o.Visible = true
						o.Sources = cut.Sources
						o.ExpectedCount, o.ExpectedSum = len(cut.Raw), cut.Sum
						if live != nil {
							live.launch(measuredCtx, n, batch+1, cut)
						}
						mu.Lock()
						current = cut
						tokens = append(tokens, cut.Token)
						mu.Unlock()
					}
				}
				o.VisibilityMS = time.Since(scheduled).Milliseconds()
				r.Batches = append(r.Batches, o)
				r.Backlog = append(r.Backlog, backlog(measuredCtx, start))
				if time.Now().After(end.Add(30 * time.Second)) {
					break
				}
			}
		}()
	}
	wg.Wait()
	if live != nil {
		live.finish()
	}
	if load != nil {
		if err := load.Finish(); err != nil {
			r.LoadError = err.Error()
		}
	}
	for {
		b := backlog(measuredCtx, start)
		r.Backlog = append(r.Backlog, b)
		if b.empty() {
			r.Drained = true
			break
		}
		if measuredCtx.Err() != nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if measurement != nil {
		cost := measurement.Finish()
		r.MeasurementCost = &cost
	} else {
		r.CostAfter = costs()
	}
	writer.ctx = ctx
	for _, tok := range tokens {
		_ = writer.call("POST", "collections/items/queries/snapshots/close", map[string]string{"token": tok}, "", nil)
	}
	grade(&r)
	if growth > 0 {
		r.Pass = r.Pass && r.SetupCost.Valid && r.MeasurementCost.Valid
	}
	return r
}
func grade(r *armReport) {
	var exact int
	var lat []int64
	r.Pass = r.SetupError == "" && len(r.Queries) > 0 && len(r.Batches) == int(r.window()/(15*time.Second)) && r.Drained
	for _, q := range r.Queries {
		lat = append(lat, q.LatencyMS)
		if q.Exact && q.StartedMS+q.LatencyMS <= r.window().Milliseconds() {
			exact++
		}
		if q.WrongAnswer {
			r.Pass = false
		}
	}
	r.ExactQPS = float64(exact) / r.window().Seconds()
	good := 0
	for _, q := range r.Queries {
		if q.Exact {
			good++
		}
	}
	if len(r.Queries) > 0 {
		r.SuccessFraction = float64(good) / float64(len(r.Queries))
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		r.P95MS = lat[(95*len(lat)+99)/100-1]
	}
	if r.Sustained {
		if len(r.QueueSamples) == 0 {
			r.Pass = false
		}
		for _, s := range r.QueueSamples {
			if s.Error != "" {
				r.Pass = false
			}
		}
	}
	for i, b := range r.Batches {
		if r.Sustained && (b.Batch != i || b.ScheduledMS != int64(i)*15000 || b.IssueMS < 0 || b.AckMS < b.IssueMS || b.VisibilityMS < b.AckMS || b.AnswersMS < b.VisibilityMS || b.AnswersMS > 15000 || b.PinnedRecords < 1 || b.Error != "") {
			r.Pass = false
		}
		if !b.Visible || b.Admitted != 5 || b.VisibilityMS > 15000 {
			r.Pass = false
		}
	}
	r.Pass = r.Pass && r.SuccessFraction >= .99 && r.P95MS <= 10000 && r.LoadError == ""
}
func TestOracleAndGrading(t *testing.T) {
	d := fixture()
	raw, sum := expected(d)
	if len(raw) != 128 || sum != 16384 {
		t.Fatalf("fixture %d/%d", len(raw), sum)
	}
	c := cut{Raw: raw, Sum: sum}
	bad := "0"
	if check(collectionapi.Result{Complete: true, Count: 128, Sum: &bad}, c, "sum") == nil {
		t.Fatal("accepted wrong sum")
	}
	r := armReport{Queries: []queryObservation{{Exact: true, LatencyMS: 1}}, Batches: []batchObservation{{}}}
	grade(&r)
	if r.Pass {
		t.Fatal("accepted missing writes")
	}
}
func TestIndependentReaderCapacity(t *testing.T) {
	if os.Getenv("READ_CAPACITY_TEST") != "1" {
		t.Skip("requires explicit local capacity Compose deployment")
	}
	// Each arm gets a new tenant by restarting the same fixed publisher/readers.
	// The outer launcher sets those identities; one invocation measures one arm.
	n := 1
	if os.Getenv("READ_CAPACITY_READERS") == "2" {
		n = 2
	}
	r := runArm(t, n)
	wire, e := json.MarshalIndent(r, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	path := os.Getenv("READ_CAPACITY_REPORT")
	if path == "" {
		t.Fatal("report path required")
	}
	if e = os.WriteFile(path, append(wire, '\n'), 0600); e != nil {
		t.Fatal(e)
	}
	t.Logf("readers=%d qps=%.3f p95_ms=%d exact_fraction=%.3f pass=%t setup_error=%s", n, r.ExactQPS, r.P95MS, r.SuccessFraction, r.Pass, r.SetupError)
	if !r.Pass {
		t.Error("frozen capacity arm failed; preserve report and run the other arm")
	}
}
