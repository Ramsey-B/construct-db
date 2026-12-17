package schemacatalog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

var testCollection = jsonprofile.Collection{TenantID: "tenant", CollectionID: "unfamiliar"}

func TestGenerationRefusesFieldPartitionAsWholeSchema(t *testing.T) {
	source := jsonprofile.Source{Collection: testCollection, Slice: "s", Snapshot: "1"}
	p, err := jsonprofile.NewRange(source, jsonprofile.DefaultLimits(), jsonprofile.FieldRange{Through: `$["a"]`})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Observe([]byte(`{"a":1,"z":2}`)); err != nil {
		t.Fatal(err)
	}
	g := Generation{Revision: 1, Profile: p.Summary()}
	if !g.Profile.Complete || g.Require(source) != ErrNotReady {
		t.Fatal("complete field partition authorized whole-source query")
	}
	// Defense against a caller accidentally changing only the version marker.
	g.Profile.Version = jsonprofile.Version
	if g.Require(source) != ErrNotReady {
		t.Fatal("relabeled partial schema authorized query")
	}
}

type memoryRepo struct {
	mu          sync.Mutex
	generations map[jsonprofile.Collection]Generation
}

func (r *memoryRepo) Load(_ context.Context, c jsonprofile.Collection) (Generation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	g, ok := r.generations[c]
	if !ok {
		return g, ErrNotFound
	}
	b, _ := json.Marshal(g)
	var copy Generation
	json.Unmarshal(b, &copy)
	return copy, nil
}
func (r *memoryRepo) Replace(_ context.Context, expected int64, p jsonprofile.Summary) (Generation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.generations == nil {
		r.generations = map[jsonprofile.Collection]Generation{}
	}
	if r.generations[p.Source.Collection].Revision != expected {
		return Generation{}, ErrConflict
	}
	g := Generation{Revision: expected + 1, Profile: p}
	r.generations[p.Source.Collection] = g
	return g, nil
}

type fakeSource struct {
	mu            sync.Mutex
	revision      int
	docs          []string
	walks, closed int
	walkErr       error
	beforeWalk    func()
}

func (s *fakeSource) change(docs ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revision++
	s.docs = docs
}
func (s *fakeSource) Discover(_ context.Context, _ string, _ int) ([]jsonprofile.Collection, string, error) {
	return []jsonprofile.Collection{testCollection}, "", nil
}
func (s *fakeSource) Open(_ context.Context, c jsonprofile.Collection) (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &fakeSnapshot{source: s, id: jsonprofile.Source{Collection: c, Slice: "current", Snapshot: fmt.Sprint(s.revision)}, docs: append([]string(nil), s.docs...), err: s.walkErr, hook: s.beforeWalk}, nil
}

type fakeSnapshot struct {
	source *fakeSource
	id     jsonprofile.Source
	docs   []string
	err    error
	hook   func()
}

func (s *fakeSnapshot) Identity() jsonprofile.Source { return s.id }
func (s *fakeSnapshot) Close() error {
	s.source.mu.Lock()
	defer s.source.mu.Unlock()
	s.source.closed++
	return nil
}
func (s *fakeSnapshot) Walk(ctx context.Context, n int64, visit func([]byte) error) (bool, error) {
	s.source.mu.Lock()
	s.source.walks++
	s.source.mu.Unlock()
	if s.hook != nil {
		s.hook()
	}
	if s.err != nil {
		return false, s.err
	}
	for i, d := range s.docs {
		if int64(i) == n {
			return false, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err := visit([]byte(d)); err != nil {
			return false, err
		}
	}
	return true, nil
}
func service(t *testing.T, source Source, repo Repository, limits jsonprofile.Limits) *Service {
	t.Helper()
	s, e := New(source, repo, limits)
	if e != nil {
		t.Fatal(e)
	}
	return s
}
func refresh(t *testing.T, s *Service) Generation {
	t.Helper()
	g, e := s.Refresh(context.Background(), testCollection)
	if e != nil {
		t.Fatal(e)
	}
	return g
}
func field(t *testing.T, g Generation, path string) jsonprofile.Field {
	t.Helper()
	for _, f := range g.Profile.Fields {
		if f.Path == path {
			return f
		}
	}
	t.Fatalf("missing field %q", path)
	return jsonprofile.Field{}
}

func TestCurrentSchemaReplacementDeletionAndRestart(t *testing.T) {
	src := &fakeSource{}
	repo := &memoryRepo{}
	limits := jsonprofile.DefaultLimits()
	s := service(t, src, repo, limits)
	src.change(`{"old":"a","items":[{"name":"x"},{"name":"y"}],"optional":null}`, `{"old":"b","items":[],"flag":true}`)
	g := refresh(t, s)
	if !g.Profile.Complete || g.Profile.RecordsProfiled != 2 {
		t.Fatal(g)
	}
	f := field(t, g, `$["items"][]["name"]`)
	if f.Documents != 1 || f.Occurrences != 2 || f.Types["string"] != 2 || !reflect.DeepEqual(f.ArrayAncestors, []string{`$["items"]`}) {
		t.Fatal(f)
	}
	if field(t, g, `$["optional"]`).Types["null"] != 1 {
		t.Fatal("null lost")
	}
	again := refresh(t, service(t, src, repo, limits))
	if again.Revision != g.Revision || src.walks != 1 {
		t.Fatal("restart/retry rescanned unchanged source")
	}
	oldID := field(t, g, `$["old"]`).ID
	src.change(`{"new":"c","old":false}`) // replace one, delete the other
	g2 := refresh(t, s)
	if g2.Revision != 2 || g2.Profile.RecordsProfiled != 1 {
		t.Fatal(g2)
	}
	f = field(t, g2, `$["old"]`)
	if f.ID != oldID || len(f.Types) != 1 || f.Types["boolean"] != 1 {
		t.Fatal("historical evidence retained", f)
	}
	if err := g.Require(g2.Profile.Source); !errors.Is(err, ErrNotReady) {
		t.Fatal("stale generation accepted")
	}
	src.change() // all deleted; a complete empty schema, not historical union
	g3 := refresh(t, s)
	if !g3.Profile.Complete || g3.Profile.RecordsSeen != 0 || len(g3.Profile.Fields) != 0 {
		t.Fatal(g3)
	}
	if src.closed != 4 {
		t.Fatal("source leak", src.closed)
	}
}

func TestSchemaBudgetsAndFailureNeverAuthorizePartial(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits func(*jsonprofile.Limits)
		docs   []string
	}{
		{"records", func(l *jsonprofile.Limits) { l.Records = 1 }, []string{`{"a":"x"}`, `{"b":"y"}`}},
		{"fields", func(l *jsonprofile.Limits) { l.Fields = 1 }, []string{`{"a":"x"}`}},
		{"duplicate", func(l *jsonprofile.Limits) {}, []string{`{"a":"x","a":"y"}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &fakeSource{}
			src.change(tc.docs...)
			repo := &memoryRepo{}
			l := jsonprofile.DefaultLimits()
			tc.limits(&l)
			g := refresh(t, service(t, src, repo, l))
			if g.Profile.Complete || g.Require(g.Profile.Source) == nil {
				t.Fatal("partial authorized", g)
			}
		})
	}
	src := &fakeSource{}
	src.change(`{"a":"x"}`)
	repo := &memoryRepo{}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	good := refresh(t, s)
	src.change(`{"a":"y"}`)
	src.walkErr = errors.New("interrupted reader")
	if _, err := s.Refresh(context.Background(), testCollection); err == nil {
		t.Fatal("scan failure ignored")
	}
	got, _ := repo.Load(context.Background(), testCollection)
	if got.Revision != good.Revision {
		t.Fatal("failed scan published")
	}
	if src.closed != 2 {
		t.Fatal("failed scan leaked cut")
	}
}

func TestSchemaStaleWorkerCannotOverwriteNewGeneration(t *testing.T) {
	src := &fakeSource{}
	src.change(`{"v":"initial"}`)
	repo := &memoryRepo{}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	refresh(t, s)
	src.change(`{"v":"old-worker"}`)
	src.beforeWalk = func() {
		src.beforeWalk = nil
		src.change(`{"v":true}`)
		refresh(t, service(t, src, repo, jsonprofile.DefaultLimits()))
	}
	if _, err := s.Refresh(context.Background(), testCollection); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	g, _ := repo.Load(context.Background(), testCollection)
	if g.Revision != 2 || field(t, g, `$["v"]`).Types["boolean"] != 1 {
		t.Fatal("stale worker overwrote current schema")
	}
}

type lostReplyRepo struct {
	Repository
	fail bool
}

func (r *lostReplyRepo) Replace(ctx context.Context, expected int64, p jsonprofile.Summary) (Generation, error) {
	g, err := r.Repository.Replace(ctx, expected, p)
	if err == nil && r.fail {
		r.fail = false
		return Generation{}, errors.New("successful commit reply lost")
	}
	return g, err
}

func TestSchemaLostPublicationReplyRecoversWithoutDoubleCounting(t *testing.T) {
	src := &fakeSource{}
	src.change(`{"current":"value"}`)
	repo := &lostReplyRepo{Repository: &memoryRepo{}, fail: true}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	if _, err := s.Refresh(context.Background(), testCollection); err == nil {
		t.Fatal("missing injected reply loss")
	}
	g := refresh(t, service(t, src, repo, jsonprofile.DefaultLimits()))
	if g.Revision != 1 || g.Profile.RecordsProfiled != 1 || src.walks != 1 || src.closed != 2 {
		t.Fatal("reply recovery replayed contributions", g)
	}
}

func TestInferredFieldIdentityPathsAndRefusal(t *testing.T) {
	src := &fakeSource{}
	src.change(`{"a.b":{"[]/~\"":"x"},"nested":[{"children":[{"name":"n"}]}],"n":9007199254740993,"mixed":true,"nullable":null}`, `{"mixed":"s","nullable":"present"}`)
	g := refresh(t, service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits()))
	for _, tc := range []struct {
		path string
		want Reference
	}{
		{`$["a.b"]["[]/~\""]`, Reference{Path: []string{"a.b", "[]/~\""}, Type: "string"}},
		{`$["nested"][]["children"][]["name"]`, Reference{Path: []string{"name"}, ArrayPaths: [][]string{{"nested"}, {"children"}}, Type: "string"}},
		{`$["nullable"]`, Reference{Path: []string{"nullable"}, Type: "string"}},
		{`$["n"]`, Reference{Path: []string{"n"}, Type: "integer"}},
	} {
		f := field(t, g, tc.path)
		got, e := g.Resolve(f.ID)
		if e != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: %+v %v", tc.path, got, e)
		}
	}
	for _, path := range []string{`$["mixed"]`, `$`} {
		if _, e := g.Resolve(field(t, g, path).ID); !errors.Is(e, ErrField) {
			t.Fatal("unsupported coercion", path, e)
		}
	}
	root, err := parsePath(`$[][]["0"]`)
	if err != nil || root.ArrayPaths[0] == nil || len(root.ArrayPaths) != 2 || root.Path[0] != "0" {
		t.Fatal(root, err)
	}
	for _, bad := range []string{"", "$.foo", "$[0]", `$["unclosed]`, `$["x"]garbage`} {
		if _, err := parsePath(bad); err == nil {
			t.Fatal("invalid path", bad)
		}
	}
	other := testCollection
	other.TenantID = "another"
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: other, Slice: "current", Snapshot: "1"}, jsonprofile.DefaultLimits())
	p.Observe([]byte(`{"nullable":"present"}`))
	otherID := field(t, Generation{Profile: p.Summary()}, `$["nullable"]`).ID
	if _, e := g.Resolve(otherID); !errors.Is(e, ErrField) {
		t.Fatal("cross tenant field resolved")
	}
	var paths []string
	after := ""
	for {
		page, e := g.FieldPage(g.Revision, after, 2)
		if e != nil {
			t.Fatal(e)
		}
		if len(page) == 0 {
			break
		}
		for _, f := range page {
			paths = append(paths, f.Path)
		}
		after = page[len(page)-1].Path
	}
	if len(paths) != len(g.Profile.Fields) {
		t.Fatal("pagination lost fields")
	}
	if _, e := g.FieldPage(g.Revision+1, "", 2); !errors.Is(e, ErrConflict) {
		t.Fatal("stale cursor accepted")
	}
}

func TestSchemaWorkerAutomaticallyCatchesChanges(t *testing.T) {
	src := &fakeSource{}
	src.change(`{"first":"x"}`)
	repo := &memoryRepo{}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, time.Millisecond, nil) }()
	wait := func(path string) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			g, e := repo.Load(ctx, testCollection)
			if e == nil {
				for _, f := range g.Profile.Fields {
					if f.Path == path {
						return
					}
				}
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("automatic inference did not catch up", path)
	}
	wait(`$["first"]`)
	src.change(`{"next":true}`)
	wait(`$["next"]`)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// Independent full-tree oracle, rather than the streaming profiler or its
// merge helpers. Replacements/deletions change the current record set each turn.
func TestSchemaMutationSequenceAgainstIndependentOracle(t *testing.T) {
	type fact struct {
		documents, occurrences int64
		types                  map[string]int64
	}
	src := &fakeSource{}
	repo := &memoryRepo{}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	docs := map[int]string{}
	for turn := 0; turn < 60; turn++ {
		key := (turn * 7) % 13
		if turn%4 == 0 {
			delete(docs, key)
		} else {
			var value any = fmt.Sprint(turn)
			if turn%3 == 0 {
				value = turn%2 == 0
			}
			if turn%5 == 0 {
				value = nil
			}
			b, _ := json.Marshal(map[string]any{"id": key, "a.b": value, "items": []any{map[string]any{"v": value}, map[string]any{"other": true}}, "optional": turn%2 == 0})
			docs[key] = string(b)
		}
		keys := make([]int, 0, len(docs))
		for key := range docs {
			keys = append(keys, key)
		}
		sort.Ints(keys)
		var raws []string
		expected := map[string]*fact{}
		for _, key := range keys {
			raw := docs[key]
			raws = append(raws, raw)
			decoder := json.NewDecoder(bytes.NewBufferString(raw))
			decoder.UseNumber()
			var doc any
			if err := decoder.Decode(&doc); err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{}
			var walk func(string, any)
			walk = func(path string, v any) {
				kind := "null"
				switch v.(type) {
				case map[string]any:
					kind = "object"
				case []any:
					kind = "array"
				case string:
					kind = "string"
				case bool:
					kind = "boolean"
				case json.Number:
					kind = "number"
				}
				f := expected[path]
				if f == nil {
					f = &fact{types: map[string]int64{}}
					expected[path] = f
				}
				f.occurrences++
				f.types[kind]++
				if !seen[path] {
					f.documents++
					seen[path] = true
				}
				switch x := v.(type) {
				case map[string]any:
					for name, child := range x {
						quoted, _ := json.Marshal(name)
						walk(path+"["+string(quoted)+"]", child)
					}
				case []any:
					for _, child := range x {
						walk(path+"[]", child)
					}
				}
			}
			walk("$", doc)
		}
		src.change(raws...)
		g := refresh(t, s)
		if !g.Profile.Complete || g.Profile.RecordsProfiled != int64(len(docs)) || len(g.Profile.Fields) != len(expected) {
			t.Fatalf("turn %d: coverage/count mismatch", turn)
		}
		for _, f := range g.Profile.Fields {
			want := expected[f.Path]
			if want == nil || f.Documents != want.documents || f.Occurrences != want.occurrences || !reflect.DeepEqual(f.Types, want.types) {
				t.Fatalf("turn %d field %s: %+v != %+v", turn, f.Path, f, want)
			}
		}
		if replay := refresh(t, s); replay.Revision != g.Revision {
			t.Fatal("retry double counted")
		}
	}
}
