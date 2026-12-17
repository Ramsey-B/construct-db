package lakecontract

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/tests/schemafixture"
)

// This gate talks only to an independently running Compose service, not an
// httptest handler or direct store. Reuse the public HTTP client helpers only.
func servingClient(t *testing.T) (*acceptanceHTTP, string, string) {
	t.Helper()
	endpoint := os.Getenv("LAKE_COLLECTION_API_URL")
	if endpoint == "" {
		t.Skip("requires running opt-in collections Compose profile")
	}
	token, prefix := os.Getenv("COLLECTION_API_TOKEN"), os.Getenv("LAKE_SERVING_COLLECTION_PREFIX")
	if token == "" || prefix == "" {
		t.Fatal("explicit fixture token and unique collection prefix required")
	}
	return &acceptanceHTTP{t: t, server: &httptest.Server{URL: endpoint}}, token, prefix
}

func checkServingDomain(t *testing.T, h *acceptanceHTTP, token, col string, d schemafixture.Domain, records map[string]string, after []collectionapi.After) {
	t.Helper()
	g := h.ready(token, col, after)
	if !g.Complete || g.RecordsSeen != int64(len(records)) {
		t.Fatal("population", g)
	}
	fields := h.fields(token, col, g)
	if err := schemafixture.CheckFields(fields, records, false); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	for _, f := range fields {
		ids[f.Path] = f.ID
		if f.Examples != nil {
			t.Fatal("examples leaked")
		}
	}
	l, r := d.Paths()
	q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: col, Mode: "records", Output: "left", Predicates: []queryspec.Predicate{{Side: "left", Field: ids[l], Op: "eq", Value: json.RawMessage(`"target"`)}, {Side: "left", Field: ids[r], Op: "eq", Value: json.RawMessage(`"chosen"`)}}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	want := map[string]string{}
	for id, raw := range records {
		if d.Matches(raw) {
			want[id] = raw
		}
		if b := h.expect(token, col, "GET", "/records/"+url.PathEscape(id), nil, "", 200); string(b) != raw {
			t.Fatal("raw fidelity")
		}
	}
	for _, mode := range []string{"records", "count"} {
		q.Plan.Mode = mode
		b := h.expect(token, col, "POST", "/queries/execute", q, "", 200)
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != int64(len(want)) || result.Source != g.Source {
			t.Fatal("query population", string(b))
		}
		if mode == "records" {
			got := map[string]string{}
			for _, row := range result.Records {
				if _, ok := got[row.ID]; ok {
					t.Fatal("duplicate result")
				}
				got[row.ID] = row.Raw
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("array scope or raw result mismatch")
			}
		}
	}
	for _, audience := range []string{"caller", "model"} {
		h.expect(token, col, "POST", "/fields/"+ids[l]+"/examples", collectionapi.ExampleRequest{Generation: g.Generation, Audience: audience}, "", 403)
	}
}

func TestLakeCollectionServing(t *testing.T) {
	h, token, prefix := servingClient(t)
	h.expect("wrong", prefix, "POST", "/schema", map[string]any{}, "", 401)
	for _, d := range schemafixture.Domains() {
		col := prefix + "-" + d.Name
		records := map[string]string{}
		var first acceptanceMutation
		for epoch := 0; epoch < 2; epoch++ {
			var after []collectionapi.After
			for i, id := range []string{"one", "two", "three", "four"} {
				raw := d.Document(41, i, epoch)
				del := epoch == 1 && i == 1
				if del {
					raw = ""
				}
				m := h.write(token, col, id, raw, del)
				h.replay(m)
				if epoch == 0 && i == 0 {
					first = m
				}
				after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
				if del {
					delete(records, id)
				} else {
					records[id] = raw
				}
			}
			if epoch == 1 {
				h.replay(first)
			}
			checkServingDomain(t, h, token, col, d, records, after)
			if epoch == 1 {
				h.expect(token, col, "GET", "/records/two", nil, "", 404)
			}
		}
	}
	t.Log("external service: six domains, 12 schema generations, 24 exact record/count queries, retries, replace/delete, raw fidelity and examples denied")
}

// Run after `compose restart collections` using the same collection prefix.
// Read-only verification proves persistence without reseeding the service.
func TestLakeCollectionServingRestart(t *testing.T) {
	h, token, prefix := servingClient(t)
	if os.Getenv("LAKE_SERVING_VERIFY_RESTART") != "1" {
		t.Skip("explicit post-restart verification only")
	}
	for _, d := range schemafixture.Domains() {
		records := map[string]string{}
		for i, id := range []string{"one", "two", "three", "four"} {
			if i != 1 {
				records[id] = d.Document(41, i, 1)
			}
		}
		checkServingDomain(t, h, token, prefix+"-"+d.Name, d, records, nil)
		h.expect(token, prefix+"-"+d.Name, "GET", "/records/two", nil, "", 404)
	}
	t.Log("external service restart: six persisted schemas, 12 exact queries and raw/deleted records verified without reseeding")
}

// For a finite recovery experiment, start the service with COLLECTION_API_POLL=1m
// and run this immediately after startup. It must observe durable-but-unpublished
// admission; otherwise the experiment is invalid, not a recovery pass.
func TestLakeCollectionServingPending(t *testing.T) {
	h, token, prefix := servingClient(t)
	if os.Getenv("LAKE_SERVING_PENDING") != "1" {
		t.Skip("explicit pending-admission experiment only")
	}
	d := schemafixture.Domains()[0]
	m := h.write(token, prefix+"-pending", "one", d.Document(41, 0, 0), false)
	b := h.expect(token, m.col, "GET", "/records/one/operations/"+url.PathEscape(m.op), nil, "", 200)
	var receipt collectionapi.Receipt
	if json.Unmarshal(b, &receipt) != nil || receipt.Published || receipt.Revision != m.revision {
		t.Fatal("experiment did not capture pending durable admission", string(b))
	}
	t.Log("durable admission observed unpublished; restart service before verifying")
}

func TestLakeCollectionServingRecovered(t *testing.T) {
	h, token, prefix := servingClient(t)
	if os.Getenv("LAKE_SERVING_PENDING_RECOVERED") != "1" {
		t.Skip("explicit post-restart pending-admission verification only")
	}
	d := schemafixture.Domains()[0]
	checkServingDomain(t, h, token, prefix+"-pending", d, map[string]string{"one": d.Document(41, 0, 0)}, nil)
	t.Log("previously unpublished admission automatically published and inferred after service restart; exact raw/count verified")
}
