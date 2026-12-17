package api

import (
	"encoding/json"
	"jsonstorage/internal/records"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCatalogAndQueryHTTP(t *testing.T) {
	store, err := records.Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler := New(store)
	call := func(method, path, body string, want int) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"r","data":{"groups":[{"name":"Finance","role":"Admin"}]}}`, 201)
	cat := call("POST", "/v1/catalog/fields/search", `{"tenant_id":"t","query":"groups role","limit":1}`, 200)
	if cat["retrieval_version"] != "lexical-bm25-v1" || len(cat["matches"].([]any)) != 1 || cat["matches"].([]any)[0].(map[string]any)["kind"] != "bm25" {
		t.Fatal("missing lexical ranking contract", cat)
	}
	ids := map[string]string{}
	for _, v := range cat["fields"].([]any) {
		f := v.(map[string]any)
		ids[f["path"].(string)] = f["field_id"].(string)
	}
	plan := records.Plan{PlanVersion: 1, TenantID: "t", Where: &records.Predicate{ArrayAny: &records.ArrayPredicate{ArrayFieldID: ids[`$["groups"]`], Where: &records.Predicate{And: []*records.Predicate{{FieldID: ids[`$["groups"][*]["name"]`], Op: "eq", Value: json.RawMessage(`"Finance"`)}, {FieldID: ids[`$["groups"][*]["role"]`], Op: "eq", Value: json.RawMessage(`"Admin"`)}}}}}, Aggregate: &records.Aggregate{Op: "record_count"}}
	raw, _ := json.Marshal(plan)
	validated := call("POST", "/v1/queries/validate", string(raw), 200)
	bound, _ := json.Marshal(validated["plan"])
	out := call("POST", "/v1/queries/execute", string(bound), 200)
	if out["count"] != float64(1) {
		t.Fatal(out)
	}
	grouped := records.Plan{PlanVersion: 1, TenantID: "t", Aggregate: &records.Aggregate{Op: "group_array_elements", ArrayFieldID: ids[`$["groups"]`], GroupFieldID: ids[`$["groups"][*]["role"]`]}, Limits: records.Limits{MaxGroups: 1, MaxArrayElements: 1}}
	raw, _ = json.Marshal(grouped)
	validatedGroups := call("POST", "/v1/queries/validate", string(raw), 200)
	boundGroups, _ := json.Marshal(validatedGroups["plan"])
	groups := call("POST", "/v1/queries/execute", string(boundGroups), 200)
	group := groups["groups"].([]any)[0].(map[string]any)
	key := group["key"].(map[string]any)
	if key["type"] != "string" || key["value"] != "Admin" || group["count"] != float64(1) || groups["estimated_array_elements"] != float64(1) {
		t.Fatal(groups)
	}
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"r2","data":{"groups":[{"name":"Other","role":"User"}]}}`, 201)
	call("POST", "/v1/queries/execute", string(boundGroups), 409)
	raw, _ = json.Marshal(grouped)
	call("POST", "/v1/queries/validate", string(raw), 429)
	grouped.Limits.MaxArrayElements = 2
	raw, _ = json.Marshal(grouped)
	call("POST", "/v1/queries/execute", string(raw), 429) // two groups exceed max_groups
	grouped.Limits.MaxGroups = 2
	grouped.Where = &records.Predicate{FieldID: ids[`$["groups"]`], Op: "array_length_gte", Value: json.RawMessage("1")}
	raw, _ = json.Marshal(grouped)
	call("POST", "/v1/queries/execute", string(raw), 200)
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"r","data":{}}`, 200)
	call("POST", "/v1/queries/execute", string(bound), 409)
	call("POST", "/v1/queries/execute", `{"plan_version":1,"tenant_id":"t","sql":"DROP TABLE heads"}`, 400)
	call("POST", "/v1/queries/execute", `{"plan_version":1,"tenant_id":"t","limits":{"max_scan_bytes":1}}`, 429)
}
