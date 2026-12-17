package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type incrementalMemory struct {
	memoryRepo
	states map[string]Checkpoint
	lose   bool
}

func (r *incrementalMemory) LoadCheckpoint(_ context.Context, c jsonprofile.Collection, p string) (Checkpoint, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.states[p]
	if !ok {
		return v, ErrNotFound
	}
	if v.Source.Collection != c {
		return Checkpoint{}, ErrNotReady
	}
	return v, nil
}
func (r *incrementalMemory) SaveCheckpoint(_ context.Context, expected int64, v Checkpoint) (Checkpoint, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.states == nil {
		r.states = map[string]Checkpoint{}
	}
	if r.states[v.Partition].Revision != expected {
		return Checkpoint{}, ErrConflict
	}
	v.Revision = expected + 1
	r.states[v.Partition] = v
	if r.lose {
		r.lose = false
		return Checkpoint{}, errors.New("lost checkpoint response")
	}
	return v, nil
}

type incrementalSource struct {
	docs     map[string]string
	revision int
	reads    int
	skip     bool
}

func (s *incrementalSource) Discover(context.Context, string, int) ([]jsonprofile.Collection, string, error) {
	return []jsonprofile.Collection{testCollection}, "", nil
}
func (s *incrementalSource) Open(_ context.Context, c jsonprofile.Collection) (Snapshot, error) {
	var records []InferenceRecord
	for id, raw := range s.docs {
		h := sha256.Sum256([]byte(raw))
		records = append(records, InferenceRecord{ID: id, Version: hex.EncodeToString(h[:]), Raw: []byte(raw)})
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return &incrementalSnapshot{source: s, records: records, id: jsonprofile.Source{Collection: c, Slice: "current", Snapshot: fmt.Sprint(s.revision)}}, nil
}

type incrementalSnapshot struct {
	source  *incrementalSource
	records []InferenceRecord
	id      jsonprofile.Source
}

func (s *incrementalSnapshot) Identity() jsonprofile.Source { return s.id }
func (s *incrementalSnapshot) Close() error                 { return nil }
func (s *incrementalSnapshot) Walk(_ context.Context, limit int64, visit func([]byte) error) (bool, error) {
	for i, r := range s.records {
		if int64(i) == limit {
			return false, nil
		}
		if e := visit(r.Raw); e != nil {
			return false, e
		}
	}
	return true, nil
}
func (s *incrementalSnapshot) Inventory(_ context.Context, limit int64) ([]Partition, bool, error) {
	var parts []Partition
	for _, prefix := range "0123456789abcdef" {
		h := sha256.New()
		p := Partition{Prefix: string(prefix)}
		for _, r := range s.records {
			if RecordPartition(r.ID) == p.Prefix {
				p.Records++
				WriteRecordToken(h, r.ID, r.Version)
			}
		}
		p.Version = hex.EncodeToString(h.Sum(nil))
		parts = append(parts, p)
	}
	return parts, int64(len(s.records)) <= limit, nil
}
func (s *incrementalSnapshot) Page(_ context.Context, p Partition, after string, limit int) (RecordPage, error) {
	out := RecordPage{Done: true}
	for _, r := range s.records {
		if RecordPartition(r.ID) != p.Prefix || r.ID <= after {
			continue
		}
		if len(out.Records) == limit {
			out.Done = false
			break
		}
		out.Records = append(out.Records, r)
		s.source.reads++
	}
	if s.source.skip && len(out.Records) > 0 {
		out.Records = out.Records[1:]
	}
	return out, nil
}

func TestIncrementalResumeReplacementDeleteAndReuse(t *testing.T) {
	src := &incrementalSource{docs: map[string]string{}, revision: 1}
	var zero, one []string
	for i := 0; len(zero) < InferencePageRecords+92 || len(one) < 25; i++ {
		id := fmt.Sprintf("id-%05d", i)
		p := RecordPartition(id)
		if p == "0" && len(zero) < InferencePageRecords+92 {
			zero = append(zero, id)
			src.docs[id] = `{"gone":true,"n":9007199254740993}`
		}
		if p == "1" && len(one) < 25 {
			one = append(one, id)
			src.docs[id] = `{"n":3,"items":[{"value":"x"}]}`
		}
	}
	repo := &incrementalMemory{lose: true}
	newService := func() *Service {
		s, e := New(src, repo, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	if _, e := newService().Refresh(context.Background(), testCollection); e == nil || errors.Is(e, ErrPending) {
		t.Fatal("missing injected response loss", e)
	}
	if src.reads != InferencePageRecords {
		t.Fatal("first page not bounded", src.reads)
	}
	if _, e := repo.Load(context.Background(), testCollection); !errors.Is(e, ErrNotFound) {
		t.Fatal("partial work became query authority", e)
	}
	// A new cut with an unchanged partition can resume its saved prefix.
	src.revision++
	finish := func() Generation {
		t.Helper()
		for i := 0; i < 20; i++ {
			g, e := newService().Refresh(context.Background(), testCollection)
			if errors.Is(e, ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			return g
		}
		t.Fatal("no convergence")
		return Generation{}
	}
	check := func(g Generation) {
		t.Helper()
		snap, _ := src.Open(context.Background(), testCollection)
		p, _ := jsonprofile.New(snap.Identity(), jsonprofile.DefaultLimits())
		_, e := snap.Walk(context.Background(), 1000000, func(raw []byte) error { return p.Observe(raw) })
		if e != nil || !reflect.DeepEqual(g.Profile, p.SummaryWithExamples()) {
			t.Fatal("incremental evidence differs from full oracle", e)
		}
	}
	g := finish()
	check(g)
	if src.reads != InferencePageRecords+117 {
		t.Fatal("resumed page reread", src.reads)
	}
	before := src.reads
	g = finish()
	if src.reads != before {
		t.Fatal("unchanged source read raw")
	}
	src.docs[one[0]] = `{"n":1.5}`
	src.revision++
	g = finish()
	check(g)
	if src.reads-before != 25 {
		t.Fatal("replacement touched unchanged partition", src.reads-before)
	}
	before = src.reads
	delete(src.docs, one[0])
	src.revision++
	g = finish()
	check(g)
	if src.reads-before != 24 {
		t.Fatal("delete touched unchanged partition", src.reads-before)
	}
	before = src.reads
	for _, id := range zero {
		delete(src.docs, id)
	}
	src.revision++
	g = finish()
	check(g)
	if src.reads != before {
		t.Fatal("empty partition re-read other data")
	}
	for _, f := range g.Profile.Fields {
		if f.Path == `$["gone"]` {
			t.Fatal("retired field retained")
		}
	}
	if len(repo.states) != 16 {
		t.Fatal("checkpoint versions accumulated", len(repo.states))
	}
	state := repo.states["0"]
	if _, e := repo.SaveCheckpoint(context.Background(), state.Revision-1, state); !errors.Is(e, ErrConflict) {
		t.Fatal("stale checkpoint writer", e)
	}
}

func TestIncrementalMissingPageRefuses(t *testing.T) {
	src := &incrementalSource{docs: map[string]string{"x": `{"n":1}`}, revision: 1, skip: true}
	repo := &incrementalMemory{}
	s, _ := New(src, repo, jsonprofile.DefaultLimits())
	for i := 0; i < 8; i++ {
		_, e := s.Refresh(context.Background(), testCollection)
		if errors.Is(e, ErrPending) {
			continue
		}
		if !errors.Is(e, ErrNotReady) {
			t.Fatal("missing population accepted", e)
		}
		if _, e = repo.Load(context.Background(), testCollection); !errors.Is(e, ErrNotFound) {
			t.Fatal(e)
		}
		return
	}
	t.Fatal("never checked missing page")
}

func TestIncrementalChangedPartitionCannotResumeOldPrefix(t *testing.T) {
	src := &incrementalSource{docs: map[string]string{}, revision: 1}
	var ids []string
	for i := 0; len(ids) < InferencePageRecords+2; i++ {
		id := fmt.Sprintf("changed-%05d", i)
		if RecordPartition(id) == "0" {
			ids = append(ids, id)
			src.docs[id] = `{"old":true}`
		}
	}
	repo := &incrementalMemory{}
	s, _ := New(src, repo, jsonprofile.DefaultLimits())
	if _, err := s.Refresh(context.Background(), testCollection); !errors.Is(err, ErrPending) || src.reads != InferencePageRecords {
		t.Fatal(err, src.reads)
	}
	// Change one of the already checkpointed records before the next turn.
	delete(src.docs, ids[0])
	src.revision++
	var g Generation
	for i := 0; i < 16; i++ {
		var err error
		g, err = s.Refresh(context.Background(), testCollection)
		if errors.Is(err, ErrPending) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	if g.Profile.RecordsSeen != int64(InferencePageRecords+1) || src.reads != 2*InferencePageRecords+1 {
		t.Fatal("reused invalid prefix", g.Profile.RecordsSeen, src.reads)
	}
	// Policy changes also rebuild, even with unchanged logical data and source.
	l := jsonprofile.DefaultLimits()
	l.SketchEntries = 32
	s, _ = New(src, repo, l)
	for i := 0; i < 16; i++ {
		var err error
		g, err = s.Refresh(context.Background(), testCollection)
		if errors.Is(err, ErrPending) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	if src.reads != 3*InferencePageRecords+2 || g.Profile.Limits.SketchEntries != 32 {
		t.Fatal("mixed profiling policies", src.reads, g.Profile.Limits)
	}
}
