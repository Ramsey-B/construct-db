package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

type collectionSearchFunc func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error)

func (f collectionSearchFunc) Collections(ctx context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
	return f(ctx, tenant, in)
}

func TestCollectionSearchHTTP(t *testing.T) {
	for _, tc := range []struct {
		name, body, query            string
		unauthorized, disabled, fail bool
		status, calls                int
	}{
		{name: "valid", body: `{"limit":2,"after_collection":"a/b","text":"fleet","field_text":"Users[].id"}`, status: 200, calls: 1},
		{name: "tags", body: `{"limit":2,"tags":["devices","managed"]}`, status: 200, calls: 1},
		{name: "mixed exact tags", body: `{"limit":2,"exact_collection":"fleet","tags":["devices"]}`, status: 400},
		{name: "unknown tenant key", body: `{"limit":2,"tenant":"other"}`, status: 400},
		{name: "exact identity", body: `{"limit":1,"exact_collection":"fleet"}`, status: 200, calls: 1},
		{name: "description prose", body: `{"limit":2,"description_text":"oxygen","after_collection":"a"}`, status: 200, calls: 1},
		{name: "mixed exact and prose", body: `{"limit":1,"exact_collection":"fleet","description_text":"oxygen"}`, status: 400},
		{name: "prose alias", body: `{"limit":1,"Description_Text":"oxygen"}`, status: 400},
		{name: "duplicate prose", body: `{"limit":1,"description_text":"oxygen","description_text":"other"}`, status: 400},
		{name: "mixed exact and text", body: `{"limit":1,"exact_collection":"fleet","text":"fleet"}`, status: 400},
		{name: "exact with cursor", body: `{"limit":1,"exact_collection":"fleet","after_collection":"a"}`, status: 400},
		{name: "duplicate", body: `{"limit":1,"limit":2}`, status: 400},
		{name: "alias", body: `{"Limit":1}`, status: 400},
		{name: "unbounded", body: `{"limit":101}`, status: 400},
		{name: "query string", body: `{"limit":1}`, query: "?tenant=other", status: 400},
		{name: "auth", body: `{"limit":1}`, unauthorized: true, status: 401},
		{name: "disabled", body: `{"limit":1}`, disabled: true, status: 422},
		{name: "failure", body: `{"limit":1}`, fail: true, status: 503, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakePorts{}
			calls := 0
			want := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "fleet", Generation: 7}}, NextCollection: "fleet", Coverage: "published_schemas_only", Freshness: "unchecked"}
			opts := Options{}
			if !tc.disabled {
				opts.Collections = collectionSearchFunc(func(ctx context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
					calls++
					var expected schemacatalog.CollectionSearch
					json.Unmarshal([]byte(tc.body), &expected)
					if tenant != "authorized" || !reflect.DeepEqual(in, expected) {
						t.Error("wrong authenticated scope/search")
					}
					if _, ok := ctx.Deadline(); !ok {
						t.Error("missing request deadline")
					}
					if tc.fail {
						return want, errors.New("private-database-error")
					}
					return want, nil
				})
			}
			s, err := NewWithOptions(f, f, f, func(*http.Request) (string, error) {
				if tc.unauthorized {
					return "", errors.New("denied")
				}
				return "authorized", nil
			}, opts)
			if err != nil {
				t.Fatal(err)
			}
			w := request(s, "POST", "/v2/collections/search"+tc.query, tc.body, nil)
			if w.Code != tc.status || calls != tc.calls || f.calls != 0 || strings.Contains(w.Body.String(), "private-database-error") {
				t.Fatal(w.Code, w.Body.String(), calls, f.calls)
			}
			if tc.status == 200 {
				var got schemacatalog.CollectionPage
				if json.Unmarshal(w.Body.Bytes(), &got) != nil || !reflect.DeepEqual(want, got) {
					t.Fatal(w.Body.String())
				}
			}
		})
	}
}
