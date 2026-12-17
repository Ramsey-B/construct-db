package collectionapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type examplePorts struct {
	fakePorts
	field jsonprofile.Field
}

func (f *examplePorts) Fields(_ context.Context, _ jsonprofile.Collection, _ FieldSearch) (FieldPage, error) {
	return FieldPage{Fields: []jsonprofile.Field{f.field}}, nil
}
func (f *examplePorts) Examples(_ context.Context, c jsonprofile.Collection, id string, revision int64) (ExampleResult, error) {
	f.calls++
	f.key.Collection = c
	return ExampleResult{FieldID: id, Generation: revision, Source: "snapshot", Examples: f.field.Examples}, f.fail
}
func TestExampleAuthorizationAndSearchPrivacy(t *testing.T) {
	f := &examplePorts{field: jsonprofile.Field{ID: "field", Examples: &jsonprofile.ValueExamples{JSON: []string{`"sensitive"`}}}}
	resolver := func(*http.Request) (string, error) { return "tenant", nil }
	s, _ := New(f, f, f, resolver)
	path := "/v2/collections/c/fields/field/examples"
	body := `{"generation":3,"audience":"caller"}`
	w := request(s, "POST", path, body, nil)
	if w.Code != 403 || f.calls != 0 || strings.Contains(w.Body.String(), "sensitive") {
		t.Fatal("not default deny", w.Code, w.Body.String())
	}
	w = request(s, "POST", "/v2/collections/c/fields/search", `{"generation":3,"limit":1}`, nil)
	if w.Code != 200 || strings.Contains(w.Body.String(), "examples") || strings.Contains(w.Body.String(), "sensitive") || f.field.Examples == nil {
		t.Fatal("search leaked/mutated", w.Body.String())
	}
	policyCalls := 0
	policy := func(_ *http.Request, c jsonprofile.Collection, id, audience string) error {
		policyCalls++
		if c.TenantID != "tenant" || c.CollectionID != "c" || id != "field" || audience != "caller" {
			return errors.New("private policy detail")
		}
		return nil
	}
	s, _ = NewWithOptions(f, f, f, resolver, Options{Examples: f, AuthorizeExamples: policy})
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{path, body, 200}, {path, `{"generation":3,"audience":"model"}`, 403},
		{"/v2/collections/other/fields/field/examples", body, 403},
		{"/v2/collections/c/fields/other/examples", body, 403},
		{path, `{"generation":0,"audience":"caller"}`, 400},
		{path, `{"generation":3,"audience":"caller","tenant_id":"other"}`, 400},
		{path, `{"generation":3,"audience":"caller","audience":"model"}`, 400},
		{path, `{"generation":3,"audience":"anything"}`, 400},
	} {
		before := f.calls
		w = request(s, "POST", tc.path, tc.body, nil)
		if w.Code != tc.status || strings.Contains(w.Body.String(), "private policy detail") || (tc.status != 200 && (f.calls != before || strings.Contains(w.Body.String(), "sensitive"))) {
			t.Fatal(tc, w.Code, w.Body.String())
		}
	}
	if f.key.TenantID != "tenant" || policyCalls != 4 {
		t.Fatal("scope/bad envelope bypass", f.key, policyCalls)
	}
	f.fail = ErrNotReady
	w = request(s, "POST", path, body, nil)
	if w.Code != 409 || strings.Contains(w.Body.String(), "sensitive") {
		t.Fatal("failure returned values", w.Code, w.Body.String())
	}
}
