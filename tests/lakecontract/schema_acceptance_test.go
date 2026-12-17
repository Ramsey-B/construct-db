package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
	"jsonstorage/tests/schemafixture"
)

type acceptanceHTTP struct {
	t                     *testing.T
	warehouse             string
	db                    *sql.DB
	a                     *lakerecords.Admission
	r                     *lakerecords.QueryReader
	server                *httptest.Server
	stop                  func()
	startWorkers          func()
	api                   *collectionapi.Server
	ports                 *lakerecords.CollectionAPI
	repo                  *schemapg.Repository
	measureCatalog        *measuredQuestionCatalog
	measureExecution      *capacityExecutor
	ingestEvidence        *ingestEvidence
	automaticScopes       []schemacatalog.IdentityScope
	inferredPolicy        *schemacatalog.InferredPolicy
	planner               collectionapi.ModelProvider
	rangeObserver         func(schemacatalog.RangeTiming)
	metadataCacheObserver func(lakerecords.MetadataCacheEvent)
	questionPolicy        collectionapi.QuestionPolicy
	modelExampleFields    map[string]map[string]bool
	executorErrorObserver func(error)
	queryPhaseObserver    func(lakerecords.QueryPhaseEvent)
	queryDiagnostic       *lakerecords.QueryDiagnosticOptions
	noWorkers             bool
	metadataNavigationV2  bool
	semanticNavigation    metanav.SemanticSearcher
}

func (h *acceptanceHTTP) open() {
	h.t.Helper()
	var err error
	load := lakeQueryLoader(h.t, h.warehouse)
	if h.ingestEvidence != nil {
		load = h.ingestEvidence.loader(load)
	}
	h.r, err = lakerecords.NewQueryReader(h.a, load, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		h.t.Fatal(err)
	}
	repo, err := schemapg.New(h.db, h.warehouse)
	if err != nil {
		h.t.Fatal(err)
	}
	if h.rangeObserver != nil {
		h.t.Cleanup(func() { h.t.Logf("checkpoint_decode_cache %+v", repo.CheckpointCacheStats()) })
	}
	for attempt := 0; attempt < 3; attempt++ {
		err = repo.Init(context.Background())
		if err == nil || !strings.Contains(err.Error(), "deadlock detected") {
			break
		}
		// Multiple fixture services can finish worker transactions as the API is
		// reopened. PostgreSQL deadlock victim selection is transient; replay the
		// idempotent metadata initialization with a finite backoff.
		time.Sleep(time.Duration(attempt+1) * 20 * time.Millisecond)
	}
	if err != nil {
		h.t.Fatal(err)
	}
	if h.semanticNavigation != nil {
		repo = repo.WithSemantic(h.semanticNavigation)
	}
	ports, err := lakerecords.NewCollectionAPI(h.a, h.r, repo)
	if err != nil {
		h.t.Fatal(err)
	}
	ports, err = ports.WithAutomaticRelationships(h.automaticScopes)
	if err != nil {
		h.t.Fatal(err)
	}
	ports, err = ports.WithInferredRelationships(h.inferredPolicy)
	if err != nil {
		h.t.Fatal(err)
	}
	h.ports, h.repo = ports, repo
	var catalog collectionapi.Catalog = ports
	if h.measureCatalog != nil {
		h.measureCatalog.Catalog = ports
		catalog = h.measureCatalog
	}
	var executor collectionapi.Executor = ports
	if h.measureExecution != nil {
		h.measureExecution.Executor = ports
		executor = h.measureExecution
	}
	if h.executorErrorObserver != nil || h.queryPhaseObserver != nil || h.queryDiagnostic != nil {
		if h.measureExecution != nil {
			h.t.Fatal("diagnostic observer cannot replace execution measurement")
		}
		// Fixture-only observation; public HTTP errors remain sanitized. Embedding
		// the concrete port preserves optional snapshot/page capabilities.
		executor = &observedSnapshotExecutor{CollectionAPI: ports, observe: h.executorErrorObserver, phase: h.queryPhaseObserver, diagnostic: h.queryDiagnostic}
	}
	var navigation schemacatalog.NavigationReader
	var intentPlanner collectionapi.ModelProvider
	if h.metadataNavigationV2 {
		navigation, intentPlanner = repo, h.planner
	}
	handler, err := collectionapi.NewWithOptions(ports, catalog, executor, func(r *http.Request) (string, error) {
		switch r.Header.Get("Authorization") {
		case "Bearer primary":
			return "acceptance-primary", nil
		case "Bearer other":
			return "acceptance-other", nil
		default:
			return "", errors.New("unauthorized")
		}
	}, collectionapi.Options{Questions: h.questionPolicy, Collections: repo, CollectionTags: repo, Navigation: navigation, Planner: h.planner, IntentPlanner: intentPlanner, UsePlanHandles: h.metadataNavigationV2, Automatic: ports, Examples: ports, Relationships: ports, RelationshipValidation: ports, Meaning: ports, ClarificationMemory: repo, WorkloadEvidence: repo, AuthorizeMeaning: func(r *http.Request, action string) (string, error) {
		if r.Header.Get("Authorization") == "Bearer primary" {
			return "fixture-operator", nil
		}
		return "", errors.New("denied")
	}, AuthorizeExamples: func(_ *http.Request, c jsonprofile.Collection, field string, audience string) error {
		if audience == "model" && c.TenantID == "acceptance-primary" && h.modelExampleFields[c.CollectionID][field] {
			return nil
		}
		// Synthetic fixture-only policy: caller examples in these six exact scopes.
		for _, d := range schemafixture.Domains() {
			if c.CollectionID == d.Name && audience == "caller" && (c.TenantID == "acceptance-primary" || c.TenantID == "acceptance-other") {
				return nil
			}
		}
		return errors.New("denied")
	}})
	if err != nil {
		h.t.Fatal(err)
	}
	h.server = httptest.NewServer(handler)
	h.api = handler
	h.startWorkers = func() {
		ctx, cancel := context.WithCancel(context.Background())
		if h.rangeObserver != nil {
			ctx = schemacatalog.WithRangeObserver(ctx, h.rangeObserver)
		}
		if h.metadataCacheObserver != nil {
			ctx = lakerecords.WithMetadataCacheObserver(ctx, h.metadataCacheObserver)
		}
		done := make(chan error, 1)
		go func() {
			done <- ports.RunWorkers(ctx, jsonprofile.DefaultLimits(), 20*time.Millisecond, func(err error) {
				if !errors.Is(err, context.Canceled) {
					h.t.Log("acceptance worker retry:", err)
				}
			})
		}()
		h.stop = func() {
			cancel()
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					h.t.Error(err)
				}
			case <-time.After(50 * time.Second):
				h.t.Fatal("worker shutdown deadline")
			}
		}
	}
	if !h.noWorkers {
		h.startWorkers()
	}
}

type observedSnapshotExecutor struct {
	*lakerecords.CollectionAPI
	observe    func(error)
	phase      func(lakerecords.QueryPhaseEvent)
	diagnostic *lakerecords.QueryDiagnosticOptions
}

func (e *observedSnapshotExecutor) context(ctx context.Context) (context.Context, error) {
	if e.phase != nil {
		ctx = lakerecords.WithQueryPhaseObserver(ctx, e.phase)
	}
	if e.diagnostic != nil {
		return lakerecords.WithQueryDiagnostic(ctx, *e.diagnostic)
	}
	return ctx, nil
}

func (e *observedSnapshotExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.Result, error) {
	var err error
	if ctx, err = e.context(ctx); err != nil {
		return collectionapi.Result{}, err
	}
	out, err := e.CollectionAPI.Execute(ctx, c, q)
	if err != nil && e.observe != nil {
		e.observe(err)
	}
	return out, err
}

func (e *observedSnapshotExecutor) StartRecordPage(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.RecordPage, error) {
	var err error
	if ctx, err = e.context(ctx); err != nil {
		return collectionapi.RecordPage{}, err
	}
	out, err := e.CollectionAPI.StartRecordPage(ctx, c, q)
	if err != nil && e.observe != nil {
		e.observe(err)
	}
	return out, err
}

func (e *observedSnapshotExecutor) StartQuerySnapshot(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.Result, error) {
	var err error
	if ctx, err = e.context(ctx); err != nil {
		return collectionapi.Result{}, err
	}
	out, err := e.CollectionAPI.StartQuerySnapshot(ctx, c, q)
	if err != nil && e.observe != nil {
		e.observe(err)
	}
	return out, err
}
func (h *acceptanceHTTP) close() {
	if h.server != nil {
		h.server.Close()
		h.server = nil
	}
	if h.stop != nil {
		h.stop()
		h.stop = nil
	}
	if h.r != nil {
		if err := h.r.Close(); err != nil {
			h.t.Error(err)
		}
		h.r = nil
	}
}
func (h *acceptanceHTTP) call(tenant, col, method, path string, body any, op string) (int, []byte) {
	h.t.Helper()
	var raw string
	if s, ok := body.(string); ok {
		raw = s
	} else if body != nil {
		b, e := json.Marshal(body)
		if e != nil {
			h.t.Fatal(e)
		}
		raw = string(b)
	}
	r, e := http.NewRequest(method, h.server.URL+"/v2/collections/"+url.PathEscape(col)+path, strings.NewReader(raw))
	if e != nil {
		h.t.Fatal(e)
	}
	r.Header.Set("Authorization", "Bearer "+tenant)
	if op != "" {
		r.Header.Set("Idempotency-Key", op)
	}
	timeout := 35 * time.Second
	if h.queryDiagnostic != nil && h.queryDiagnostic.Timeout+10*time.Second > timeout {
		timeout = h.queryDiagnostic.Timeout + 10*time.Second
	}
	client := http.Client{Timeout: timeout}
	resp, e := client.Do(r)
	if e != nil {
		h.t.Fatal(e)
	}
	defer resp.Body.Close()
	b, e := io.ReadAll(resp.Body)
	if e != nil {
		h.t.Fatal(e)
	}
	return resp.StatusCode, b
}
func (h *acceptanceHTTP) expect(tenant, col, method, path string, body any, op string, status int) []byte {
	h.t.Helper()
	code, b := h.call(tenant, col, method, path, body, op)
	if code != status {
		h.t.Fatalf("%s %s/%s: %d want %d: %s", method, col, path, code, status, b)
	}
	return b
}

type acceptanceMutation struct {
	tenant, col, id, raw, op string
	deleting                 bool
	revision                 int64
}

func (h *acceptanceHTTP) write(tenant, col, id, raw string, deleting bool) acceptanceMutation {
	h.t.Helper()
	path := "/records/" + url.PathEscape(id)
	b := h.expect(tenant, col, "POST", path+"/operations", nil, "", 201)
	var token struct {
		Operation string `json:"operation_id"`
	}
	if json.Unmarshal(b, &token) != nil || token.Operation == "" {
		h.t.Fatal(string(b))
	}
	m := acceptanceMutation{tenant: tenant, col: col, id: id, raw: raw, op: token.Operation, deleting: deleting}
	m.revision = h.replay(m)
	return m
}
func (h *acceptanceHTTP) replay(m acceptanceMutation) int64 {
	h.t.Helper()
	method := "PUT"
	if m.deleting {
		method = "DELETE"
	}
	b := h.expect(m.tenant, m.col, method, "/records/"+url.PathEscape(m.id), m.raw, m.op, 202)
	var receipt collectionapi.Receipt
	if json.Unmarshal(b, &receipt) != nil || receipt.Revision < 1 {
		h.t.Fatal(string(b))
	}
	if m.revision != 0 && m.revision != receipt.Revision {
		h.t.Fatal("retry changed revision")
	}
	return receipt.Revision
}
func (h *acceptanceHTTP) ready(tenant, col string, after []collectionapi.After) collectionapi.Schema {
	return h.readyWithin(tenant, col, after, 45*time.Second)
}
func (h *acceptanceHTTP) readyWithin(tenant, col string, after []collectionapi.After, timeout time.Duration) collectionapi.Schema {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		code, b := h.call(tenant, col, "POST", "/schema", map[string]any{"after": after}, "")
		var g collectionapi.Schema
		if code == 200 && json.Unmarshal(b, &g) == nil && g.State == "ready" {
			return g
		}
		if code != 200 && code != 409 {
			h.t.Fatal(code, string(b))
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatal("schema did not catch up", tenant, col)
	return collectionapi.Schema{}
}
func (h *acceptanceHTTP) fields(tenant, col string, g collectionapi.Schema) []jsonprofile.Field {
	h.t.Helper()
	// Schema.Source is the observed data cut; a stale but complete published
	// generation describes CatalogSource. Do not require ingestion to stop.
	source := g.Source
	if g.CatalogSource != "" {
		source = g.CatalogSource
	}
	var out []jsonprofile.Field
	cursor := ""
	// Finite test traversal, including the >2048-field range-publication fixture.
	// Production endpoints still return the same seven fields requested per page.
	for pages := 0; pages < 1024; pages++ {
		b := h.expect(tenant, col, "POST", "/fields/search", collectionapi.FieldSearch{Generation: g.Generation, Limit: 7, AfterPath: cursor}, "", 200)
		var page collectionapi.FieldPage
		if json.Unmarshal(b, &page) != nil || page.Generation != g.Generation || page.Source != source || !page.CoverageComplete {
			h.t.Fatal("mixed generation", string(b))
		}
		for _, f := range page.Fields {
			if cursor != "" && f.Path <= cursor {
				h.t.Fatal("repeated cursor", f.Path)
			}
			cursor = f.Path
			out = append(out, f)
		}
		if page.NextPath == "" {
			return out
		}
		if page.NextPath != cursor {
			h.t.Fatal("cursor mismatch")
		}
	}
	h.t.Fatal("unbounded field pagination")
	return nil
}

func TestLakeSchemaCrossDomainAcceptance(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	defer h.close()
	h.open()
	domains := schemafixture.Domains()
	states := map[string]map[string]string{}
	generations := map[string]collectionapi.Schema{}
	identities := map[string]map[string]string{}
	var first acceptanceMutation
	checks, queries := 0, 0
	concurrentReads := 0
	for epoch := 0; epoch < 3; epoch++ {
		after := map[string][]collectionapi.After{}
		for _, d := range domains {
			if states[d.Name] == nil {
				states[d.Name] = map[string]string{}
			}
			for i := 0; i < 8; i++ {
				if epoch == 1 && i != 0 && i != 1 && i != 2 && i != 5 {
					continue
				}
				id := fmt.Sprintf("record/%d", i)
				deleting := epoch == 1 && i == 1
				raw := ""
				if !deleting {
					raw = d.Document(17, i, epoch)
				}
				m := h.write("primary", d.Name, id, raw, deleting)
				if epoch == 0 && i == 0 && d.Name == domains[0].Name {
					first = m
				}
				if i%3 == 0 {
					h.replay(m)
				} // duplicate delivery cannot double count
				if epoch > 0 && d.Name == domains[0].Name && i == 0 {
					// Reads of an unchanged collection must still succeed while
					// another collection has a new write and active workers.
					stable := domains[len(domains)-1].Name
					old := generations[stable]
					probe := collectionapi.Query{Generation: old.Generation, Plan: queryspec.Plan{Collection: stable, Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
					b := h.expect("primary", stable, "POST", "/queries/execute", probe, "", 200)
					var result collectionapi.Result
					if json.Unmarshal(b, &result) != nil || !result.Complete || result.Source != old.Source || result.Count != int64(len(states[stable])) {
						t.Fatal("concurrent read of unchanged collection", string(b))
					}
					concurrentReads++
				}
				after[d.Name] = append(after[d.Name], collectionapi.After{RecordID: id, OperationID: m.op})
				if deleting {
					delete(states[d.Name], id)
				} else {
					states[d.Name][id] = raw
				}
			}
		}
		// A retained old operation cannot resurrect its payload after replacement.
		if epoch == 1 {
			h.replay(first)
		}
		// Reconstruct HTTP/reader/repository and automatic workers with writes
		// potentially still pending. No manual Refresh call or hand-made catalog.
		if epoch == 1 {
			h.close()
			h.open()
		}
		for _, d := range domains {
			g := h.ready("primary", d.Name, after[d.Name])
			records := states[d.Name]
			if g.RecordsSeen != int64(len(records)) || g.RecordsProfiled != int64(len(records)) || !g.Complete {
				t.Fatal("population", d.Name, g)
			}
			fields := h.fields("primary", d.Name, g)
			if err := schemafixture.CheckFields(fields, records, false); err != nil {
				t.Fatalf("epoch %d %s: %v", epoch, d.Name, err)
			}
			ids := map[string]string{}
			for _, f := range fields {
				ids[f.Path] = f.ID
				if old := identities[d.Name][f.Path]; old != "" && old != f.ID {
					t.Fatal("unstable identity", d.Name, f.Path)
				}
			}
			identities[d.Name] = ids
			left, right := d.Paths()
			if ids[left] == "" || ids[right] == "" {
				t.Fatal("query field missing", d.Name)
			}
			q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: d.Name, Output: "left", Mode: "records", Predicates: []queryspec.Predicate{{Side: "left", Field: ids[left], Op: "eq", Value: json.RawMessage(`"target"`)}, {Side: "left", Field: ids[right], Op: "eq", Value: json.RawMessage(`"chosen"`)}}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
			want := map[string]string{}
			for id, raw := range records {
				if d.Matches(raw) {
					want[id] = raw
				}
			}
			b := h.expect("primary", d.Name, "POST", "/queries/execute", q, "", 200)
			var result collectionapi.Result
			if json.Unmarshal(b, &result) != nil || !result.Complete || result.Source != g.Source || result.Generation != g.Generation || result.Count != int64(len(want)) {
				t.Fatal("query population", d.Name, string(b))
			}
			got := map[string]string{}
			for _, row := range result.Records {
				if _, ok := got[row.ID]; ok {
					t.Fatal("duplicate parent result")
				}
				got[row.ID] = row.Raw
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("cross-element match or changed raw bytes", d.Name)
			}
			queries++
			q.Plan.Mode = "count"
			b = h.expect("primary", d.Name, "POST", "/queries/execute", q, "", 200)
			if json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != int64(len(want)) {
				t.Fatal("exact count", d.Name, string(b))
			}
			queries++
			if old := generations[d.Name]; old.Generation > 0 {
				q.Generation = old.Generation
				h.expect("primary", d.Name, "POST", "/queries/execute", q, "", 409)
				q.Generation = g.Generation
			}
			// A scalar-to-container drift remains described but cannot silently
			// authorize the former scalar predicate. It becomes queryable again.
			drift := `$["metadata"]["drift"]`
			if d.Name == "root-array" {
				drift = `$[]["metadata"]["drift"]`
			}
			q.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: ids[drift], Op: "eq", Value: json.RawMessage(`"stable"`)}}
			if epoch == 1 {
				h.expect("primary", d.Name, "POST", "/queries/execute", q, "", 422)
			} else {
				b = h.expect("primary", d.Name, "POST", "/queries/execute", q, "", 200)
				if json.Unmarshal(b, &result) != nil || result.Count != int64(len(records)) {
					t.Fatal("restored scalar", d.Name, string(b))
				}
				queries++
			}
			for _, id := range schemafixture.IDs(records) {
				if b := h.expect("primary", d.Name, "GET", "/records/"+url.PathEscape(id), nil, "", 200); string(b) != records[id] {
					t.Fatal("raw byte mismatch", d.Name, id)
				}
			}
			if epoch == 1 {
				h.expect("primary", d.Name, "GET", "/records/record%2F1", nil, "", 404)
			}
			b = h.expect("primary", d.Name, "POST", "/fields/"+ids[left]+"/examples", collectionapi.ExampleRequest{Generation: g.Generation, Audience: "caller"}, "", 200)
			var examples collectionapi.ExampleResult
			if json.Unmarshal(b, &examples) != nil {
				t.Fatal(string(b))
			}
			if err := schemafixture.CheckExamples(examples.Examples, schemafixture.Facts(records)[left]); err != nil {
				t.Fatal(err)
			}
			generations[d.Name] = g
			checks++
		}
	}
	// Same caller IDs and collection name under another tenant have independent
	// fields, raw records and query authority, not merely different HTTP tokens.
	d := domains[0]
	raw := d.Document(97, 0, 0)
	m := h.write("other", d.Name, "record/0", raw, false)
	g := h.ready("other", d.Name, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	fields := h.fields("other", d.Name, g)
	if err := schemafixture.CheckFields(fields, map[string]string{"record/0": raw}, false); err != nil {
		t.Fatal(err)
	}
	left, _ := d.Paths()
	var otherID string
	for _, f := range fields {
		if f.Path == left {
			otherID = f.ID
		}
	}
	if otherID == "" || otherID == identities[d.Name][left] {
		t.Fatal("cross-tenant field identity")
	}
	if b := h.expect("other", d.Name, "GET", "/records/record%2F0", nil, "", 200); string(b) != raw {
		t.Fatal("cross-tenant raw")
	}
	q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: d.Name, Mode: "count", Output: "left", Predicates: []queryspec.Predicate{{Side: "left", Field: identities[d.Name][left], Op: "eq", Value: json.RawMessage(`"target"`)}}}, Limits: queryspec.Limits{Rows: 10, Bytes: 8192}}
	h.expect("other", d.Name, "POST", "/queries/execute", q, "", 422)
	if checks != 18 || queries != 48 || concurrentReads != 2 {
		t.Fatal("acceptance matrix shrank", checks, queries, concurrentReads)
	}
	t.Logf("independent cross-domain oracle: %d primary generations + tenant collision; %d exact record/count/restored-type queries + %d concurrent unchanged-collection reads; six shapes, three mutation epochs, retries, restart, paged schema, examples, drift/refusal and raw fidelity; warehouse=%s", checks, queries, concurrentReads, warehouse)
}
