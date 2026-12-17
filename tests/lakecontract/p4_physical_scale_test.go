package lakecontract

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const p4PayloadBytes = 48 << 10

var p4Collections = []string{"principals", "assets", "packages", "asset_groups"}

type p4Relationship struct {
	name, left, right, leftPath, rightPath string
}

var p4Relationships = []p4Relationship{
	{"asset-owner", "assets", "principals", `$["ownerRef"]`, `$["principalKey"]`},
	{"package-asset", "packages", "assets", `$["assetRef"]`, `$["assetKey"]`},
	{"group-asset", "asset_groups", "assets", `$["members"][]["assetRef"]`, `$["assetKey"]`},
}

var p4RejectedRelationships = []p4Relationship{
	{"boolean-enabled-compliant", "principals", "assets", `$["enabled"]`, `$["compliant"]`},
	{"boolean-compliant-active", "assets", "asset_groups", `$["compliant"]`, `$["active"]`},
	{"boolean-approved-enabled", "packages", "principals", `$["software"][]["approved"]`, `$["enabled"]`},
}

func p4VolumeRaw(collection string, i int) string {
	seed := int64(104729*(i+1) + 1009*len(collection))
	payload := make([]byte, p4PayloadBytes)
	_, _ = rand.New(rand.NewSource(seed)).Read(payload)
	padding := base64.StdEncoding.EncodeToString(payload)
	principal, asset := fmt.Sprintf("u%06d", i), fmt.Sprintf("d%06d", i)
	switch collection {
	case "principals":
		return fmt.Sprintf(` {"principalKey":%q,"enabled":%t,"department":%q,"payload":%q} `, principal, i%2 == 0, []string{"engineering", "finance", "operations"}[i%3], padding)
	case "assets":
		cost := strconv.FormatInt(int64(i+1), 10)
		if i == 2 {
			cost = "9007199254740993"
		}
		return fmt.Sprintf(` {"assetKey":%q,"ownerRef":%q,"platform":%q,"compliant":%t,"cost":%s,"payload":%q} `, asset, principal, []string{"windows", "linux", "macos"}[i%3], i%4 != 0, cost, padding)
	case "packages":
		software := `[{"name":"Notepad++","version":"8.6.2","approved":true}]`
		if i%2 != 0 {
			software = `[{"name":"Notepad++","version":"other","approved":true},{"name":"Other","version":"8.6.2","approved":true}]`
		} else if i%5 == 0 {
			software = `[{"name":"Notepad++","version":"8.6.2","approved":false}]`
		}
		return fmt.Sprintf(` {"assetRef":%q,"software":%s,"state":"observed","payload":%q} `, asset, software, padding)
	case "asset_groups":
		return fmt.Sprintf(` {"groupKey":%q,"active":%t,"members":[{"assetRef":%q}],"payload":%q} `, fmt.Sprintf("g%06d", i), i%3 != 0, asset, padding)
	default:
		panic("unknown P4 collection")
	}
}

func p4PublishRange(t *testing.T, a *lakerecords.Admission, begin, end int) (int64, map[string]collectionapi.After) {
	t.Helper()
	var logical int64
	after := map[string]collectionapi.After{}
	for _, collection := range p4Collections {
		c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}
		for start := begin; start < end; start += 64 {
			var writes []lakerecords.Write
			for i := start; i < min(start+64, end); i++ {
				raw := p4VolumeRaw(collection, i)
				logical += int64(len(raw))
				id := fmt.Sprintf("r%06d", i)
				write := newQueueWrite(t, a, c, id, raw)
				writes = append(writes, write)
				after[collection] = collectionapi.After{RecordID: id, OperationID: write.OperationID}
			}
			publishQueue(t, a, writes...)
		}
	}
	return logical, after
}

func p4RefreshTree(t *testing.T, h *acceptanceHTTP, tree *treeFixture, after map[string]collectionapi.After) {
	p4RefreshTreeWithin(t, h, tree, after, 45*time.Second)
}

func p4RefreshTreeWithin(t *testing.T, h *acceptanceHTTP, tree *treeFixture, after map[string]collectionapi.After, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for _, collection := range p4Collections {
		var cut []collectionapi.After
		if after[collection].OperationID != "" {
			cut = []collectionapi.After{after[collection]}
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatal("P4 schema catch-up deadline exceeded")
		}
		generation := h.readyWithin("primary", collection, cut, remaining)
		tree.generations[collection] = generation
		tree.fields[collection] = map[string]string{}
		for _, field := range h.fields("primary", collection, generation) {
			tree.fields[collection][field.Path] = field.ID
		}
	}
}

func p4StartRelationshipWorkers(t *testing.T, h *acceptanceHTTP) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 2)
	closers := make([]func() error, 0, 2)
	for i := 0; i < 2; i++ {
		handlers, closeReader, err := h.ports.BackgroundAutomationHandlers(h.repo, nil)
		if err != nil {
			t.Fatal(err)
		}
		closers = append(closers, closeReader)
		runner := backgroundwork.Runner{
			Store: h.repo, Handlers: handlers,
			Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10},
			Lease:  time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond,
			CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second,
		}
		go func() { done <- runner.Run(ctx) }()
	}
	return func() {
		cancel()
		for i := 0; i < 2; i++ {
			select {
			case err := <-done:
				if err != nil && err != context.Canceled {
					t.Error(err)
				}
			case <-time.After(5 * time.Second):
				t.Error("P4 relationship worker failed to stop")
			}
		}
		for _, closeReader := range closers {
			if err := closeReader(); err != nil {
				t.Error(err)
			}
		}
	}
}

func p4FindRelationship(t *testing.T, h *acceptanceHTTP, tree treeFixture, expected p4Relationship) (schemacatalog.AutomaticRelationshipRecord, bool) {
	t.Helper()
	after := ""
	for pageNumber := 0; pageNumber < 8; pageNumber++ {
		page, err := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", expected.left, after, 32)
		if err != nil {
			t.Fatal(err)
		}
		for _, relation := range page.Relations {
			definition := relation.Evidence.Definition
			direct := definition.Left.Collection == expected.left && definition.Right.Collection == expected.right &&
				definition.Left.Generation == tree.generations[expected.left].Generation && definition.Right.Generation == tree.generations[expected.right].Generation &&
				len(definition.Pairs) == 1 && definition.Pairs[0].Left == tree.fields[expected.left][expected.leftPath] && definition.Pairs[0].Right == tree.fields[expected.right][expected.rightPath]
			reverse := definition.Left.Collection == expected.right && definition.Right.Collection == expected.left &&
				definition.Left.Generation == tree.generations[expected.right].Generation && definition.Right.Generation == tree.generations[expected.left].Generation &&
				len(definition.Pairs) == 1 && definition.Pairs[0].Left == tree.fields[expected.right][expected.rightPath] && definition.Pairs[0].Right == tree.fields[expected.left][expected.leftPath]
			if relation.State == schemacatalog.AutomaticInferredState && (direct || reverse) {
				return relation, true
			}
		}
		if page.NextID == "" {
			break
		}
		after = page.NextID
	}
	return schemacatalog.AutomaticRelationshipRecord{}, false
}

func p4WaitRelationships(t *testing.T, h *acceptanceHTTP, tree treeFixture) map[string]schemacatalog.AutomaticRelationshipRecord {
	return p4WaitRelationshipsWithin(t, h, tree, 90*time.Second)
}

func p4WaitRelationshipsWithin(t *testing.T, h *acceptanceHTTP, tree treeFixture, timeout time.Duration) map[string]schemacatalog.AutomaticRelationshipRecord {
	t.Helper()
	deadline := time.Now().Add(timeout)
	found := map[string]schemacatalog.AutomaticRelationshipRecord{}
	for time.Now().Before(deadline) {
		for _, expected := range p4Relationships {
			if relation, ok := p4FindRelationship(t, h, tree, expected); ok {
				found[expected.name] = relation
			}
		}
		if len(found) == len(p4Relationships) {
			return found
		}
		time.Sleep(25 * time.Millisecond)
	}
	for _, expected := range p4Relationships {
		t.Logf("p4_relationship name=%s ready=%t", expected.name, found[expected.name].ID != "")
	}
	t.Fatal("P4 automatic relationships did not become ready")
	return nil
}

func p4DiscoverRelationships(t *testing.T, h *acceptanceHTTP, tree treeFixture) map[string]schemacatalog.AutomaticRelationshipRecord {
	return p4DiscoverRelationshipsWithin(t, h, tree, 90*time.Second)
}

func p4DiscoverRelationshipsWithin(t *testing.T, h *acceptanceHTTP, tree treeFixture, timeout time.Duration) map[string]schemacatalog.AutomaticRelationshipRecord {
	t.Helper()
	stop := p4StartRelationshipWorkers(t, h)
	defer stop()
	relationships := p4WaitRelationshipsWithin(t, h, tree, timeout)
	p4RejectNoiseRelationships(t, h, tree)
	return relationships
}

func p4RejectNoiseRelationships(t *testing.T, h *acceptanceHTTP, tree treeFixture) {
	t.Helper()
	for _, rejected := range p4RejectedRelationships {
		if relation, ok := p4FindRelationship(t, h, tree, rejected); ok {
			t.Fatalf("P4 low-signal relationship became executable: name=%s id=%s", rejected.name, relation.ID)
		}
	}
}

func p4WaitProjectionArtifacts(t *testing.T, ctx context.Context, db *sql.DB, warehouse string) {
	t.Helper()
	for ctx.Err() == nil {
		var artifacts, pending int
		err := db.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM lake_admission.projection_artifacts WHERE namespace=$1),
 (SELECT count(*) FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND requested>completed)`, warehouse).Scan(&artifacts, &pending)
		if err != nil {
			t.Fatal(err)
		}
		if artifacts == len(p4Collections) && pending == 0 {
			t.Logf("p4_projection_artifacts version=scalar-projection-artifact-v1 ready=%d", artifacts)
			return
		}
		select {
		case <-ctx.Done():
			break
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatal("projection artifacts did not converge", ctx.Err())
}

func p4PhysicalBytes(t *testing.T, warehouse string) (int64, int) {
	return p4PhysicalBytesWithin(t, warehouse, 90*time.Second)
}

func p4PhysicalBytesWithin(t *testing.T, warehouse string, timeout time.Duration) (int64, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	var total int64
	files := map[string]bool{}
	for _, collection := range p4Collections {
		snapshot, err := lakeQueryLoader(t, warehouse)(ctx, ingestTable(collection))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := engine.QueryContext(ctx, `SELECT file_path FROM iceberg_metadata(?) WHERE status!='DELETED'`, snapshot.MetadataLocation)
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		for rows.Next() {
			var path string
			if err := rows.Scan(&path); err != nil {
				t.Fatal(err)
			}
			if files[path] {
				continue
			}
			files[path] = true
			paths = append(paths, path)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		rows.Close()
		for _, path := range paths {
			var compressed int64
			if err := engine.QueryRowContext(ctx, `SELECT coalesce(sum(total_compressed_size),0) FROM parquet_metadata(?)`, path).Scan(&compressed); err != nil {
				t.Fatal(err)
			}
			total += compressed
		}
	}
	return total, len(files)
}

type p4Expected struct {
	count int64
	sum   string
	raw   string
}

type p4ProfileOperator struct {
	Name        string  `json:"name"`
	TimingMS    float64 `json:"timing_ms"`
	Cardinality int64   `json:"cardinality"`
	RowsScanned int64   `json:"rows_scanned"`
	FilesRead   int64   `json:"files_read,omitempty"`
}

type p4ProfileSummary struct {
	LatencyMS       float64             `json:"latency_ms"`
	CPUMS           float64             `json:"cpu_ms"`
	BytesRead       int64               `json:"bytes_read"`
	BytesWritten    int64               `json:"bytes_written"`
	PeakBufferBytes int64               `json:"peak_buffer_bytes"`
	PeakSpillBytes  int64               `json:"peak_spill_bytes"`
	RowsScanned     int64               `json:"rows_scanned"`
	Operators       []p4ProfileOperator `json:"operators"`
}

func p4ProfileNumber(m map[string]any, name string) float64 {
	value, _ := m[name].(float64)
	return value
}

func p4SummarizeProfile(raw []byte) (p4ProfileSummary, error) {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return p4ProfileSummary{}, err
	}
	summary := p4ProfileSummary{
		LatencyMS:       1000 * p4ProfileNumber(root, "latency"),
		CPUMS:           1000 * p4ProfileNumber(root, "cpu_time"),
		BytesRead:       int64(p4ProfileNumber(root, "total_bytes_read")),
		BytesWritten:    int64(p4ProfileNumber(root, "total_bytes_written")),
		PeakBufferBytes: int64(p4ProfileNumber(root, "system_peak_buffer_memory")),
		PeakSpillBytes:  int64(p4ProfileNumber(root, "system_peak_temp_dir_size")),
		RowsScanned:     int64(p4ProfileNumber(root, "cumulative_rows_scanned")),
	}
	operators := map[string]*p4ProfileOperator{}
	var walk func(map[string]any)
	walk = func(node map[string]any) {
		if name, _ := node["operator_name"].(string); name != "" {
			op := operators[name]
			if op == nil {
				op = &p4ProfileOperator{Name: name}
				operators[name] = op
			}
			op.TimingMS += 1000 * p4ProfileNumber(node, "operator_timing")
			op.Cardinality += int64(p4ProfileNumber(node, "operator_cardinality"))
			op.RowsScanned += int64(p4ProfileNumber(node, "operator_rows_scanned"))
			if extra, ok := node["extra_info"].(map[string]any); ok {
				for _, key := range []string{"Total Files Read", "Scanning Files"} {
					if value, ok := extra[key].(string); ok {
						var files int64
						if _, err := fmt.Sscan(value, &files); err == nil {
							op.FilesRead += files
						}
					}
				}
			}
		}
		if children, ok := node["children"].([]any); ok {
			for _, child := range children {
				if childMap, ok := child.(map[string]any); ok {
					walk(childMap)
				}
			}
		}
	}
	walk(root)
	for _, operator := range operators {
		summary.Operators = append(summary.Operators, *operator)
	}
	sort.Slice(summary.Operators, func(i, j int) bool {
		if summary.Operators[i].TimingMS != summary.Operators[j].TimingMS {
			return summary.Operators[i].TimingMS > summary.Operators[j].TimingMS
		}
		return summary.Operators[i].Name < summary.Operators[j].Name
	})
	return summary, nil
}

func p4RunMatchingDiagnostic(t *testing.T, warehouse string, db *sql.DB, a *lakerecords.Admission, policy *schemacatalog.InferredPolicy, tree treeFixture, relationships map[string]schemacatalog.AutomaticRelationshipRecord, n int) p4ProfileSummary {
	t.Helper()
	profilePath := filepath.Join(t.TempDir(), "p4-matching-profile.json")
	test := p4Queries(t, tree, relationships, n)[0]
	diagnostic := lakerecords.QueryDiagnosticOptions{Timeout: 55 * time.Second, ProfilePath: profilePath}
	reader := &acceptanceHTTP{
		t: t, warehouse: warehouse, db: db, a: a, inferredPolicy: policy, noWorkers: true, queryDiagnostic: &diagnostic,
		queryPhaseObserver: func(event lakerecords.QueryPhaseEvent) {
			if event.End {
				t.Logf("p4_diagnostic_phase phase=%s index=%d elapsed_ms=%d", event.Phase, event.Index, event.Elapsed.Milliseconds())
			}
		},
	}
	reader.open()
	started := time.Now()
	body := reader.expect("primary", "assets", "POST", "/queries/execute", test.q, "", 200)
	var result collectionapi.Result
	if err := json.Unmarshal(body, &result); err != nil {
		reader.close()
		t.Fatal(err)
	}
	p4Grade(t, test.name+"/diagnostic", test.want, result)
	reader.close()
	raw, err := os.ReadFile(profilePath)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := p4SummarizeProfile(raw)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(summary)
	t.Logf("p4_matching_diagnostic product_pass=false wall_ms=%d profile=%s", time.Since(started).Milliseconds(), encoded)
	return summary
}

func p4FilteredExpected(n int) p4Expected {
	count := int64(0)
	total := new(big.Int)
	for i := 0; i < n; i++ {
		if i%2 != 0 || i%3 == 0 || i%5 == 0 {
			continue
		}
		count++
		if i == 2 {
			total.Add(total, big.NewInt(9007199254740993))
		} else {
			total.Add(total, big.NewInt(int64(i+1)))
		}
	}
	return p4Expected{count: count, sum: total.String(), raw: p4VolumeRaw("assets", 2)}
}

func p4Queries(t *testing.T, tree treeFixture, relationships map[string]schemacatalog.AutomaticRelationshipRecord, n int) []struct {
	name string
	q    collectionapi.Query
	want p4Expected
} {
	t.Helper()
	ids := make([]string, 0, len(p4Relationships))
	for _, expected := range p4Relationships {
		ids = append(ids, relationships[expected.name].ID)
	}
	base := tree.query("assets", []string{"assets", "asset_groups", "packages", "principals"}, ids)
	for index, expected := range p4Relationships {
		base.Relationships[index].Revision = relationships[expected.name].Revision
	}
	filtered := []queryspec.Predicate{
		tree.pred("principals", `$["enabled"]`, queryspec.OpEqual, "true"),
		tree.pred("asset_groups", `$["active"]`, queryspec.OpEqual, "true"),
		tree.pred("packages", `$["software"][]["name"]`, queryspec.OpEqual, `"Notepad++"`),
		tree.pred("packages", `$["software"][]["version"]`, queryspec.OpEqual, `"8.6.2"`),
		tree.pred("packages", `$["software"][]["approved"]`, queryspec.OpEqual, "true"),
	}
	expected := p4FilteredExpected(n)
	clone := func() collectionapi.Query {
		b, _ := json.Marshal(base)
		var out collectionapi.Query
		_ = json.Unmarshal(b, &out)
		return out
	}
	broad := clone()
	broad.Plan.Mode = "count"
	selective := clone()
	selective.Plan.Mode, selective.Plan.Predicates = "count", filtered
	sum := clone()
	sum.Plan.Mode, sum.Plan.Predicates, sum.Plan.SumField = "sum", filtered, tree.fields["assets"][`$["cost"]`]
	raw := clone()
	raw.Plan.Mode = "records"
	raw.Plan.Predicates = append(append([]queryspec.Predicate(nil), filtered...), tree.pred("assets", `$["assetKey"]`, queryspec.OpEqual, `"d000002"`))
	return []struct {
		name string
		q    collectionapi.Query
		want p4Expected
	}{
		{"broad-count", broad, p4Expected{count: int64(n)}},
		{"selective-count", selective, p4Expected{count: expected.count}},
		{"selective-sum", sum, p4Expected{count: expected.count, sum: expected.sum}},
		{"selective-raw", raw, p4Expected{count: 1, raw: expected.raw}},
	}
}

func p4Grade(t *testing.T, name string, want p4Expected, result collectionapi.Result) {
	t.Helper()
	if !result.Complete || result.Count != want.count || len(result.ExecutedQueries) != 1 {
		t.Fatalf("%s incomplete/wrong count/query trace: complete=%t count=%d want=%d traces=%d", name, result.Complete, result.Count, want.count, len(result.ExecutedQueries))
	}
	if want.sum != "" && (result.Sum == nil || *result.Sum != want.sum) {
		t.Fatalf("%s wrong sum: got=%v want=%s", name, result.Sum, want.sum)
	}
	if want.raw != "" && (len(result.Records) != 1 || result.Records[0].ID != "r000002" || result.Records[0].Raw != want.raw) {
		t.Fatalf("%s wrong original record", name)
	}
}

func p4RunQueries(t *testing.T, warehouse string, db *sql.DB, a *lakerecords.Admission, policy *schemacatalog.InferredPolicy, tree treeFixture, relationships map[string]schemacatalog.AutomaticRelationshipRecord, n int) {
	p4RunQueriesObserved(t, warehouse, db, a, policy, tree, relationships, n, nil)
}

func p4RunQueriesObserved(t *testing.T, warehouse string, db *sql.DB, a *lakerecords.Admission, policy *schemacatalog.InferredPolicy, tree treeFixture, relationships map[string]schemacatalog.AutomaticRelationshipRecord, n int, observe func(error)) {
	t.Helper()
	for _, test := range p4Queries(t, tree, relationships, n) {
		reader := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, inferredPolicy: policy, noWorkers: true, executorErrorObserver: observe,
			queryPhaseObserver: func(event lakerecords.QueryPhaseEvent) {
				if event.End {
					t.Logf("p4_query_phase name=%s phase=%s index=%d elapsed_ms=%d", test.name, event.Phase, event.Index, event.Elapsed.Milliseconds())
				}
			},
		}
		reader.open()
		start := time.Now()
		body := reader.expect("primary", "assets", "POST", "/queries/execute", test.q, "", 200)
		var cold collectionapi.Result
		if err := json.Unmarshal(body, &cold); err != nil {
			t.Fatal(err)
		}
		coldElapsed := time.Since(start)
		p4Grade(t, test.name+"/cold", test.want, cold)
		start = time.Now()
		body = reader.expect("primary", "assets", "POST", "/queries/execute", test.q, "", 200)
		var warm collectionapi.Result
		if err := json.Unmarshal(body, &warm); err != nil {
			t.Fatal(err)
		}
		warmElapsed := time.Since(start)
		p4Grade(t, test.name+"/warm", test.want, warm)
		reader.close()
		t.Logf("p4_query name=%s records=%d cold_ms=%d warm_ms=%d count=%d", test.name, n, coldElapsed.Milliseconds(), warmElapsed.Milliseconds(), cold.Count)
	}
}

func TestLakeP4PhysicalExtendedRetainedDiagnostic(t *testing.T) {
	warehouse := os.Getenv("LAKE_P4_RETAINED_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained P4 extended diagnostic only")
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	admission, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err := json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy, noWorkers: true}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTree(t, h, &tree, nil)
	relationships := p4WaitRelationships(t, h, tree)
	p4RunQueriesObserved(t, warehouse, db, admission, &policy, tree, relationships, 2048, func(err error) {
		t.Logf("p4_extended_executor_error type=%T error=%v memory_current=%s memory_peak=%s memory_events=%q", err, err, capacityFile("memory.current"), capacityFile("memory.peak"), capacityFile("memory.events"))
	})
}

func TestLakeP4PhysicalScale(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_PHYSICAL_SCALE") != "1" {
		t.Skip("explicit frozen P4 physical-scale gate only")
	}
	if capacityFile("cpu.max") != "400000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("P4 physical-scale gate requires frozen 4 CPU / 2 GiB application profile")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err := json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
	warehouse, db, store, a, _ := queueFixture(t)
	for _, collection := range p4Collections {
		if err := store.EnsureCollection(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}); err != nil {
			t.Fatal(err)
		}
	}
	logical, after := p4PublishRange(t, a, 0, 128)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, inferredPolicy: &policy}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTree(t, h, &tree, after)
	for rung, records := range []int{128, 512} {
		if records != 128 {
			h.stop()
			h.stop = nil
			added, nextAfter := p4PublishRange(t, a, 128, records)
			logical += added
			h.startWorkers()
			p4RefreshTree(t, h, &tree, nextAfter)
		}
		started := time.Now()
		relationships := p4DiscoverRelationships(t, h, tree)
		physical, files := p4PhysicalBytes(t, warehouse)
		minimumLogical := []int64{32 << 20, 128 << 20}[rung]
		minimumPhysical := []int64{24 << 20, 96 << 20}[rung]
		if logical < minimumLogical || physical < minimumPhysical {
			t.Fatalf("P4 byte rung is not physical: logical=%d/%d parquet=%d/%d", logical, minimumLogical, physical, minimumPhysical)
		}
		p4RunQueries(t, warehouse, db, a, &policy, tree, relationships, records)
		names := make([]string, 0, len(relationships))
		for name := range relationships {
			names = append(names, name)
		}
		sort.Strings(names)
		t.Logf("p4_physical_rung warehouse=%s records_per_collection=%d logical_raw_bytes=%d parquet_compressed_column_bytes=%d live_files=%d relationship_ready_ms=%d relationships=%v", warehouse, records, logical, physical, files, time.Since(started).Milliseconds(), names)
	}
}

func TestLakeP4PhysicalExtended(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_P4_PHYSICAL_EXTENDED") != "1" {
		t.Skip("explicit frozen P4 extended physical-scale gate only")
	}
	if capacityFile("cpu.max") != "400000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("P4 extended physical-scale gate requires frozen 4 CPU / 2 GiB application profile")
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err := json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
	beforeEvents := sustainedMemoryEvents()
	started := time.Now()
	warehouse, db, store, admission, _ := queueFixture(t)
	for _, collection := range p4Collections {
		if err := store.EnsureCollection(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}); err != nil {
			t.Fatal(err)
		}
	}
	logical, after := p4PublishRange(t, admission, 0, 2048)
	seedElapsed := time.Since(started)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTree(t, h, &tree, after)
	relationshipStarted := time.Now()
	relationships := p4DiscoverRelationships(t, h, tree)
	relationshipElapsed := time.Since(relationshipStarted)
	physical, files := p4PhysicalBytes(t, warehouse)
	if logical < 512<<20 || physical < 384<<20 {
		t.Fatalf("P4 extended byte rung is not physical: logical=%d/%d parquet=%d/%d", logical, 512<<20, physical, 384<<20)
	}
	p4RunQueries(t, warehouse, db, admission, &policy, tree, relationships, 2048)
	afterEvents := sustainedMemoryEvents()
	for _, event := range []string{"oom", "oom_kill", "oom_group_kill"} {
		if afterEvents[event]-beforeEvents[event] != 0 {
			t.Fatalf("P4 extended rung produced memory event %s=%d", event, afterEvents[event]-beforeEvents[event])
		}
	}
	t.Logf("p4_physical_extended warehouse=%s records_per_collection=2048 logical_raw_bytes=%d parquet_compressed_column_bytes=%d live_files=%d seed_ms=%d relationship_ready_ms=%d total_ms=%d memory_current=%s memory_peak=%s memory_events=%q", warehouse, logical, physical, files, seedElapsed.Milliseconds(), relationshipElapsed.Milliseconds(), time.Since(started).Milliseconds(), capacityFile("memory.current"), capacityFile("memory.peak"), capacityFile("memory.events"))
}

func p4ReplacementRaw(t *testing.T, i, arm, sequence int) string {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal([]byte(p4VolumeRaw("assets", i)), &document); err != nil {
		t.Fatal(err)
	}
	document["payload"] = document["payload"].(string) + fmt.Sprintf("-arm%d-%02d", arm, sequence)
	wire, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return string(wire)
}

func p4ResourceReplay(ctx context.Context, endpoint string, snapshot collectionapi.QuerySnapshot, query collectionapi.Query) ([]byte, error) {
	wire, err := json.Marshal(map[string]any{"token": snapshot.Token, "query": query})
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v2/collections/assets/queries/snapshots/execute", strings.NewReader(string(wire)))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer primary")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, (2<<20)+1))
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK || len(body) > 2<<20 {
		return nil, fmt.Errorf("snapshot replay HTTP %d: %s", response.StatusCode, body)
	}
	return body, nil
}

func TestLakeP4AddedResourceArm(t *testing.T) {
	runP4ResourceArm(t, false)
}

func TestLakeP4ReaderSaturationArm(t *testing.T) {
	runP4ResourceArm(t, true)
}

func runP4ResourceArm(t *testing.T, saturation bool) {
	enabled := os.Getenv("LAKE_P4_ADDED_RESOURCE") == "1"
	if saturation {
		enabled = os.Getenv("LAKE_P4_READER_SATURATION") == "1"
	}
	if os.Getenv("LAKE_INTEGRATION") != "1" || !enabled {
		t.Skip("explicit frozen P4 added-resource arm only")
	}
	readers, err := strconv.Atoi(os.Getenv("LAKE_P4_RESOURCE_READERS"))
	if err != nil || (readers != 1 && readers != 2) {
		t.Fatal("LAKE_P4_RESOURCE_READERS must be 1 or 2")
	}
	wantCPU := map[int]string{1: "200000 100000", 2: "400000 100000"}[readers]
	if capacityFile("cpu.max") != wantCPU || capacityFile("memory.max") != "2147483648" {
		t.Fatalf("P4 resource arm mismatch: readers=%d cpu=%s memory=%s", readers, capacityFile("cpu.max"), capacityFile("memory.max"))
	}
	policyBytes, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err := json.Unmarshal(policyBytes, &policy); err != nil {
		t.Fatal(err)
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
	warehouse, db, store, admission, _ := queueFixture(t)
	for _, collection := range p4Collections {
		if err := store.EnsureCollection(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection}); err != nil {
			t.Fatal(err)
		}
	}
	logical, after := p4PublishRange(t, admission, 0, 512)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, inferredPolicy: &policy}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	p4RefreshTree(t, h, &tree, after)
	relationships := p4DiscoverRelationships(t, h, tree)
	physical, _ := p4PhysicalBytes(t, warehouse)
	if logical < 128<<20 || physical < 96<<20 {
		t.Fatalf("resource arm fixture is not the qualified physical rung: logical=%d physical=%d", logical, physical)
	}
	allQueries := p4Queries(t, tree, relationships, 512)
	queries := []struct {
		name     string
		query    collectionapi.Query
		want     p4Expected
		snapshot collectionapi.QuerySnapshot
		pinned   collectionapi.Result
	}{
		{name: allQueries[0].name, query: allQueries[0].q, want: allQueries[0].want},
		{name: allQueries[2].name, query: allQueries[2].q, want: allQueries[2].want},
		{name: allQueries[3].name, query: allQueries[3].q, want: allQueries[3].want},
	}
	for i := range queries {
		body := h.expect("primary", "assets", http.MethodPost, "/queries/snapshots/start", queries[i].query, "", http.StatusOK)
		if err := json.Unmarshal(body, &queries[i].pinned); err != nil || queries[i].pinned.Snapshot == nil {
			t.Fatalf("missing P4 pinned snapshot: %v %s", err, body)
		}
		p4Grade(t, queries[i].name+"/pin", queries[i].want, queries[i].pinned)
		queries[i].snapshot = *queries[i].pinned.Snapshot
	}
	readerAdmission := admission
	var meter *publicationMeter
	if saturation {
		meter = &publicationMeter{objects: map[string]publicationObjectCost{}}
		target, _ := url.Parse("http://minio:9000")
		proxy := httputil.NewSingleHostReverseProxy(target)
		direct := proxy.Director
		proxy.Director = func(request *http.Request) {
			direct(request)
			path := request.URL.Path
			meter.add(path, 1, 0, 0)
			if request.Body != nil {
				request.Body = &publicationBody{request.Body, func(n int) { meter.add(path, 0, 0, int64(n)) }}
			}
		}
		proxy.ModifyResponse = func(response *http.Response) error {
			path := response.Request.URL.Path
			response.Body = &publicationBody{response.Body, func(n int) { meter.add(path, 0, int64(n), 0) }}
			return nil
		}
		bucket := httptest.NewServer(proxy)
		defer bucket.Close()
		readerStore, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(bucket.URL, "http://")), "lake", "generic")
		if err != nil {
			t.Fatal(err)
		}
		readerAdmission, err = lakerecords.NewAdmission(db, readerStore, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		if err = readerAdmission.Init(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	readerServers := make([]*acceptanceHTTP, readers)
	for i := range readerServers {
		readerServers[i] = &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: readerAdmission, inferredPolicy: &policy, noWorkers: true}
		readerServers[i].open()
		defer readerServers[i].close()
	}
	type task struct{ wave, query int }
	type answer struct {
		task
		elapsed time.Duration
		result  collectionapi.Result
		err     error
		writes  int64
	}
	deadline := 90 * time.Second
	if saturation {
		deadline = 3 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	replacements := make([]string, 12)
	for i := range replacements {
		replacements[i] = p4ReplacementRaw(t, 400+i, readers, i)
	}
	var submitted atomic.Int64
	runTasks := func(waves int) ([]answer, time.Duration) {
		total := waves * len(queries)
		jobs := make(chan task, total)
		answers := make(chan answer, total)
		var workers sync.WaitGroup
		for reader := 0; reader < readers; reader++ {
			workers.Add(1)
			go func(reader int) {
				defer workers.Done()
				for job := range jobs {
					before := submitted.Load()
					began := time.Now()
					body, err := p4ResourceReplay(ctx, readerServers[reader].server.URL, queries[job.query].snapshot, queries[job.query].query)
					out := answer{task: job, elapsed: time.Since(began), err: err, writes: submitted.Load() - before}
					if err == nil {
						err = json.Unmarshal(body, &out.result)
						out.err = err
					}
					answers <- out
				}
			}(reader)
		}
		started := time.Now()
		for wave := 0; wave < waves; wave++ {
			if !saturation {
				if err := workloadWait(ctx, started.Add(100*time.Millisecond+time.Duration(wave)*100*time.Millisecond)); err != nil {
					t.Fatal(err)
				}
			}
			for query := range queries {
				jobs <- task{wave: wave, query: query}
			}
		}
		close(jobs)
		workers.Wait()
		elapsed := time.Since(started)
		close(answers)
		out := make([]answer, 0, total)
		for answer := range answers {
			out = append(out, answer)
		}
		return out, elapsed
	}
	gradeAnswers := func(phase string, answers []answer) int {
		overlaps := 0
		for _, got := range answers {
			if got.err != nil {
				t.Fatal(got.err)
			}
			p4Grade(t, fmt.Sprintf("%s/%s-wave-%d", queries[got.query].name, phase, got.wave), queries[got.query].want, got.result)
			pinned := queries[got.query].pinned
			if !reflect.DeepEqual(got.result.Collections, pinned.Collections) || !reflect.DeepEqual(got.result.Relationships, pinned.Relationships) || got.result.Generation != pinned.Generation || got.result.Source != pinned.Source {
				t.Fatal("historical replay changed source vector")
			}
			if got.writes > 0 {
				overlaps++
			}
			t.Logf("p4_resource_query phase=%s readers=%d wave=%d name=%s elapsed_ms=%d overlapping_writes=%d", phase, readers, got.wave, queries[got.query].name, got.elapsed.Milliseconds(), got.writes)
		}
		return overlaps
	}
	var coldElapsed time.Duration
	var coldIO publicationReadCost
	if saturation {
		before := meter.snapshot()
		coldAnswers, elapsed := runTasks(1)
		coldElapsed = elapsed
		gradeAnswers("cold", coldAnswers)
		coldIO = publicationCost(before, meter.snapshot())
	}
	steadyStarted := time.Now()
	spacing := 100 * time.Millisecond
	writeLead := 100 * time.Millisecond
	waves := 2
	if saturation {
		spacing = 500 * time.Millisecond
		writeLead = 0
		waves = 8
	}
	writerDone := make(chan error, 1)
	afterWrites := make(chan map[string]collectionapi.After, 1)
	go func() {
		latest := map[string]collectionapi.After{}
		for i := 0; i < 12; i++ {
			if err := workloadWait(ctx, steadyStarted.Add(writeLead+time.Duration(i)*spacing)); err != nil {
				writerDone <- err
				return
			}
			id := fmt.Sprintf("r%06d", 400+i)
			operationBody, err := ingestHTTP(ctx, h.server.URL, "assets", id, http.MethodPost, "/operations", "", "", http.StatusCreated)
			var operation struct {
				ID string `json:"operation_id"`
			}
			if err == nil {
				err = json.Unmarshal(operationBody, &operation)
				if operation.ID == "" {
					err = fmt.Errorf("missing operation id")
				}
			}
			if err == nil {
				_, err = ingestHTTP(ctx, h.server.URL, "assets", id, http.MethodPut, "", replacements[i], operation.ID, http.StatusAccepted)
			}
			if err != nil {
				writerDone <- err
				return
			}
			latest["assets"] = collectionapi.After{RecordID: id, OperationID: operation.ID}
			submitted.Add(1)
		}
		afterWrites <- latest
		writerDone <- nil
	}()
	var beforeIO map[string]publicationObjectCost
	if saturation {
		beforeIO = meter.snapshot()
	}
	beforeCPU := capacityCPU()
	steadyAnswers, queryElapsed := runTasks(waves)
	afterCPU := capacityCPU()
	for key, value := range beforeCPU {
		afterCPU[key] -= value
	}
	overlaps := gradeAnswers("steady", steadyAnswers)
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	writeAfter := <-afterWrites
	minimumOverlap := 1
	if saturation {
		minimumOverlap = 3
	}
	if submitted.Load() != 12 || overlaps < minimumOverlap {
		t.Fatalf("P4 resource traffic did not overlap: writes=%d overlapping_queries=%d", submitted.Load(), overlaps)
	}
	p4RefreshTree(t, h, &tree, writeAfter)
	relationships = p4DiscoverRelationships(t, h, tree)
	current := p4Queries(t, tree, relationships, 512)
	p4RunQueries(t, warehouse, db, admission, &policy, tree, relationships, 512)
	for i := range queries {
		h.expect("primary", queries[i].snapshot.Collection, http.MethodPost, "/queries/snapshots/close", map[string]string{"token": queries[i].snapshot.Token}, "", http.StatusNoContent)
	}
	queryCount := waves * len(queries)
	throughput := float64(queryCount) / queryElapsed.Seconds()
	if saturation {
		steadyIO := publicationCost(beforeIO, meter.snapshot())
		coldWire, _ := json.Marshal(coldIO)
		steadyWire, _ := json.Marshal(steadyIO)
		cpuWire, _ := json.Marshal(afterCPU)
		t.Logf("p4_reader_saturation warehouse=%s readers=%d cpu=%s logical_raw_bytes=%d parquet_compressed_column_bytes=%d cold_exact=3 cold_elapsed_ms=%d cold_io=%s steady_exact=%d current_exact=%d writes=12 overlapping_queries=%d steady_elapsed_ms=%d steady_throughput_qps=%.6f steady_io=%s cpu=%s memory_current=%s memory_peak=%s", warehouse, readers, capacityFile("cpu.max"), logical, physical, coldElapsed.Milliseconds(), coldWire, queryCount, len(current)*2, overlaps, queryElapsed.Milliseconds(), throughput, steadyWire, cpuWire, capacityFile("memory.current"), capacityFile("memory.peak"))
		return
	}
	t.Logf("p4_resource_arm warehouse=%s readers=%d cpu=%s logical_raw_bytes=%d parquet_compressed_column_bytes=%d exact_historical=%d exact_current=%d writes=12 overlapping_queries=%d query_elapsed_ms=%d throughput_qps=%.6f", warehouse, readers, capacityFile("cpu.max"), logical, physical, queryCount, len(current)*2, overlaps, queryElapsed.Milliseconds(), throughput)
}
