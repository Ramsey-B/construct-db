package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type tagStore struct {
	value schemacatalog.CollectionTags
	calls int
	scope jsonprofile.Collection
	actor string
}

func (s *tagStore) GetCollectionTags(_ context.Context, c jsonprofile.Collection) (schemacatalog.CollectionTags, error) {
	s.scope = c
	return s.value, nil
}
func (s *tagStore) PutCollectionTags(_ context.Context, c jsonprofile.Collection, actor string, in schemacatalog.CollectionTagsWrite) (schemacatalog.CollectionTags, error) {
	s.calls++
	s.scope = c
	s.actor = actor
	if in.ExpectedRevision != s.value.Revision {
		return schemacatalog.CollectionTags{}, schemacatalog.ErrConflict
	}
	s.value = schemacatalog.CollectionTags{Revision: s.value.Revision + 1, Tags: in.Tags}
	return s.value, nil
}

func TestCollectionTagsHTTP(t *testing.T) {
	f := &fakePorts{}
	store := &tagStore{value: schemacatalog.CollectionTags{Tags: []string{}}}
	s, _ := NewWithOptions(f, f, f, func(*http.Request) (string, error) { return "tenant", nil }, Options{CollectionTags: store})
	path := "/v2/collections/intune_devices/tags"
	if w := request(s, "PUT", path, `{"expected_revision":0,"tags":["devices"]}`, nil); w.Code != 403 || store.calls != 0 {
		t.Fatal(w.Code)
	}
	s.options.AuthorizeMeaning = func(_ *http.Request, action string) (string, error) {
		if action != "collection.tags.write" {
			return "", errors.New("action")
		}
		return "operator", nil
	}
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"expected_revision":0,"tags":[" Devices ","devices","Intune"]}`, 200},
		{`{"expected_revision":0,"tags":[]}`, 409},
		{`{"tags":[]}`, 400}, {`{"expected_revision":1}`, 400}, {`{"expected_revision":1,"tags":null}`, 400},
		{`{"expected_revision":1,"tags":[""]}`, 400}, {`{"expected_revision":1,"tags":[],"tenant":"other"}`, 400},
	} {
		if w := request(s, "PUT", path, tc.body, nil); w.Code != tc.status {
			t.Fatal(tc, w.Code, w.Body.String())
		}
	}
	if store.actor != "operator" || store.scope.TenantID != "tenant" || !reflect.DeepEqual(store.value.Tags, []string{"devices", "intune"}) {
		t.Fatal(store)
	}
	w := request(s, "GET", path, "", nil)
	var out schemacatalog.CollectionTags
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || !reflect.DeepEqual(out, store.value) {
		t.Fatal(w.Body.String())
	}
	if w = request(s, "PUT", path, `{"expected_revision":1,"tags":[]}`, nil); w.Code != 200 || store.value.Revision != 2 || len(store.value.Tags) != 0 {
		t.Fatal(w.Body.String())
	}
	if f.calls != 0 {
		t.Fatal("tags touched record storage")
	}
}

func TestQuestionCollectionTagsArePlannerHints(t *testing.T) {
	p, _ := questionFixture(t)
	store := &tagStore{value: schemacatalog.CollectionTags{Revision: 3, Tags: []string{"devices"}}}
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		calls++
		var meta QuestionContext
		if json.Unmarshal(raw, &meta) != nil || len(meta.Collections) != 1 || !reflect.DeepEqual(meta.Collections[0].Tags, []string{"devices"}) || meta.Collections[0].TagsRevision != 3 || len(meta.Relations) != 0 {
			t.Fatal(string(raw))
		}
		return queryProposal(queryspec.Plan{Collection: "things", Mode: "count", Output: "left"}), nil
	}))
	s.options.CollectionTags = store
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 200 || calls != 1 || p.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), calls, p.executions)
	}
	if !sameCollectionTags([]string{" Devices ", "a"}, []string{"a", "devices"}) || sameCollectionTags([]string{"devices"}, nil) {
		t.Fatal("cursor filters")
	}
}
