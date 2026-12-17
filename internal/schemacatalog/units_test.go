package schemacatalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type unitMemory struct {
	memoryRepo
	states map[string]UnitCheckpoint
	lose   bool
}

func (r *unitMemory) LoadUnit(_ context.Context, c jsonprofile.Collection, id string) (UnitCheckpoint, error) {
	v, ok := r.states[id]
	if !ok {
		return v, ErrNotFound
	}
	return v, nil
}
func (r *unitMemory) SaveUnit(_ context.Context, expected int64, v UnitCheckpoint) (UnitCheckpoint, error) {
	if r.states == nil {
		r.states = map[string]UnitCheckpoint{}
	}
	if r.states[v.ID].Revision != expected {
		return UnitCheckpoint{}, ErrConflict
	}
	v.Revision = expected + 1
	r.states[v.ID] = v
	if r.lose {
		r.lose = false
		return UnitCheckpoint{}, errors.New("lost unit reply")
	}
	return v, nil
}
func (r *unitMemory) PruneUnits(_ context.Context, g Generation, ids []string) error {
	keep := map[string]bool{}
	for _, id := range ids {
		keep[id] = true
	}
	for id := range r.states {
		if !keep[id] {
			delete(r.states, id)
		}
	}
	return nil
}

type unitSource struct {
	docs            map[int][]InferenceRecord
	revision, reads int
	bad             bool
	physical        bool
}

func (s *unitSource) Discover(context.Context, string, int) ([]jsonprofile.Collection, string, error) {
	return []jsonprofile.Collection{testCollection}, "", nil
}
func (s *unitSource) Open(context.Context, jsonprofile.Collection) (Snapshot, error) {
	snap := &unitSnapshot{owner: s, id: jsonprofile.Source{Collection: testCollection, Slice: "current", Snapshot: fmt.Sprint(s.revision)}, records: map[string][]InferenceRecord{}}
	for n, records := range s.docs {
		id := fmt.Sprintf("%064x", n)
		wire, _ := json.Marshal(records)
		snap.parts = append(snap.parts, SourceUnit{ID: id, Version: UnitDigest(id + string(wire)), MaxRecords: int64(len(records))})
		snap.records[id] = append([]InferenceRecord(nil), records...)
	}
	sort.Slice(snap.parts, func(i, j int) bool { return snap.parts[i].ID < snap.parts[j].ID })
	return snap, nil
}

type unitSnapshot struct {
	owner   *unitSource
	id      jsonprofile.Source
	parts   []SourceUnit
	records map[string][]InferenceRecord
}

func (s *unitSnapshot) Identity() jsonprofile.Source { return s.id }
func (s *unitSnapshot) Close() error                 { return nil }
func (s *unitSnapshot) Walk(_ context.Context, limit int64, visit func([]byte) error) (bool, error) {
	var n int64
	for _, part := range s.parts {
		for _, r := range s.records[part.ID] {
			if n == limit {
				return false, nil
			}
			n++
			if e := visit(r.Raw); e != nil {
				return false, e
			}
		}
	}
	return true, nil
}
func (s *unitSnapshot) Units(context.Context) ([]SourceUnit, bool, error) {
	if s.owner.bad && len(s.parts) > 0 {
		s.parts = append(s.parts, s.parts[0])
	}
	return s.parts, true, nil
}
func (s *unitSnapshot) UnitPage(_ context.Context, u SourceUnit, after string, limit int) (RecordPage, error) {
	if s.owner.physical {
		start := 0
		if after != "" {
			if !strings.HasPrefix(after, "row:") {
				return RecordPage{}, ErrNotReady
			}
			var err error
			start, err = strconv.Atoi(strings.TrimPrefix(after, "row:"))
			if err != nil || start < 0 || start > len(s.records[u.ID]) {
				return RecordPage{}, ErrNotReady
			}
		}
		end := min(start+limit, len(s.records[u.ID]))
		s.owner.reads += end - start
		return RecordPage{Records: append([]InferenceRecord(nil), s.records[u.ID][start:end]...), Cursor: fmt.Sprintf("row:%d", end), Done: end == len(s.records[u.ID])}, nil
	}
	p := RecordPage{Done: true}
	for _, r := range s.records[u.ID] {
		if r.ID <= after {
			continue
		}
		if len(p.Records) == limit {
			p.Done = false
			break
		}
		p.Records = append(p.Records, r)
		s.owner.reads++
	}
	return p, nil
}

func TestNativeUnitsAcceptOpaquePhysicalCursorWithoutIDOrdering(t *testing.T) {
	src := &unitSource{revision: 1, physical: true, docs: map[int][]InferenceRecord{1: {}}}
	for i := 0; i < InferencePageRecords+1; i++ {
		src.docs[1] = append(src.docs[1], InferenceRecord{ID: fmt.Sprintf("id-%05d", InferencePageRecords-i), Raw: []byte(`{"v":1}`)})
	}
	repo := &unitMemory{}
	service, err := New(src, repo, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.Refresh(context.Background(), testCollection); !errors.Is(err, ErrPending) || src.reads != InferencePageRecords {
		t.Fatal("physical first page", src.reads, err)
	}
	g, err := service.Refresh(context.Background(), testCollection)
	if err != nil || g.Profile.RecordsSeen != int64(InferencePageRecords+1) || src.reads != InferencePageRecords+1 {
		t.Fatal("physical completion", src.reads, g.Profile.RecordsSeen, err)
	}

	src = &unitSource{revision: 1, physical: true, docs: map[int][]InferenceRecord{1: {
		{ID: "duplicate", Raw: []byte(`{}`)}, {ID: "duplicate", Raw: []byte(`{}`)},
	}}}
	service, _ = New(src, &unitMemory{}, jsonprofile.DefaultLimits())
	if _, err = service.Refresh(context.Background(), testCollection); !errors.Is(err, ErrNotReady) {
		t.Fatal("physical duplicate accepted", err)
	}
}

func TestNativeUnitsResumeAcrossSnapshotsReplaceAndRemove(t *testing.T) {
	ctx := context.Background()
	src := &unitSource{revision: 1, docs: map[int][]InferenceRecord{}}
	for i := 0; i < InferencePageRecords+2; i++ {
		src.docs[1] = append(src.docs[1], InferenceRecord{ID: fmt.Sprintf("a-%05d", i), Raw: []byte(`{"n":3,"array":[{"x":"a"}]}`)})
	}
	repo := &unitMemory{lose: true}
	service := func() *Service {
		s, e := New(src, repo, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	if _, e := service().Refresh(ctx, testCollection); e == nil || errors.Is(e, ErrPending) {
		t.Fatal(e)
	}
	if src.reads != InferencePageRecords {
		t.Fatal(src.reads)
	}
	// Writes to another unit must not restart the partially profiled first unit.
	src.revision++
	src.docs[2] = []InferenceRecord{{ID: "b", Raw: []byte(`{"retired":true}`)}}
	finish := func() Generation {
		for i := 0; i < 20; i++ {
			g, e := service().Refresh(ctx, testCollection)
			if errors.Is(e, ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			p, e := jsonprofile.New(g.Profile.Source, jsonprofile.DefaultLimits())
			if e != nil {
				t.Fatal(e)
			}
			for _, rows := range src.docs {
				for _, r := range rows {
					if e = p.Observe(r.Raw); e != nil {
						t.Fatal(e)
					}
				}
			}
			want, _ := json.Marshal(p.SummaryWithExamples())
			got, _ := json.Marshal(g.Profile)
			if string(want) != string(got) {
				t.Fatal("unit union differs from rebuild")
			}
			return g
		}
		t.Fatal("never completed")
		return Generation{}
	}
	finish()
	if src.reads != InferencePageRecords+3 {
		t.Fatal("partial unit restarted", src.reads)
	}
	src.docs[2][0].Raw = []byte(`{"new":true}`)
	src.revision++
	finish()
	if src.reads != InferencePageRecords+4 {
		t.Fatal("unchanged unit read", src.reads)
	}
	delete(src.docs, 2)
	src.revision++
	finish()
	if src.reads != InferencePageRecords+4 || len(repo.states) != 1 {
		t.Fatal("removed contribution/cache retained", src.reads, len(repo.states))
	}
	delete(src.docs, 1)
	src.revision++
	g := finish()
	if g.Profile.RecordsSeen != 0 || len(repo.states) != 0 {
		t.Fatal("empty source", g, len(repo.states))
	}
}

func TestNativeUnitsRejectDuplicateAndRecordBudget(t *testing.T) {
	src := &unitSource{revision: 1, docs: map[int][]InferenceRecord{1: {{ID: "a", Raw: []byte(`{}`)}, {ID: "b", Raw: []byte(`{}`)}}}, bad: true}
	repo := &unitMemory{}
	s, _ := New(src, repo, jsonprofile.DefaultLimits())
	if _, e := s.Refresh(context.Background(), testCollection); !errors.Is(e, ErrNotReady) {
		t.Fatal(e)
	}
	src.bad = false
	limits := jsonprofile.DefaultLimits()
	limits.Records = 1
	s, _ = New(src, repo, limits)
	g, e := s.Refresh(context.Background(), testCollection)
	if e != nil || g.Profile.Complete {
		t.Fatal(g, e)
	}
	// A large unfinished file must hit the collection budget before EOF, rather
	// than persist arbitrarily many pages waiting to reject the final union.
	src.docs[1] = nil
	for i := 0; i < 2*InferencePageRecords+44; i++ {
		src.docs[1] = append(src.docs[1], InferenceRecord{ID: fmt.Sprintf("r%05d", i), Raw: []byte(`{}`)})
	}
	src.reads = 0
	limits.Records = int64(InferencePageRecords + 1)
	s, _ = New(src, &unitMemory{}, limits)
	if _, e = s.Refresh(context.Background(), testCollection); !errors.Is(e, ErrPending) {
		t.Fatal(e)
	}
	g, e = s.Refresh(context.Background(), testCollection)
	if e != nil || g.Profile.Complete || src.reads != 2*InferencePageRecords {
		t.Fatal("unfinished unit escaped coverage budget", src.reads, g, e)
	}
}

func TestNativeUnitsUpgradeExampleEvidence(t *testing.T) {
	ctx := context.Background()
	src := &unitSource{revision: 1, docs: map[int][]InferenceRecord{1: {{ID: "a", Raw: []byte(`{"v":"shared"}`)}, {ID: "b", Raw: []byte(`{"v":"shared"}`)}}}}
	repo := &unitMemory{}
	s, err := New(src, repo, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	g, err := s.Refresh(ctx, testCollection)
	if err != nil {
		t.Fatal(err)
	}
	// Existing catalog and durable unit carry the previous schema/codec epoch.
	// Its evidence is deliberately opaque to the new reader: source binding must
	// reset cursor/EOF and reprofile instead of decoding or reusing old counts.
	g.Profile.Version = jsonprofile.CardinalityVersion
	if _, err = repo.Replace(ctx, g.Revision, g.Profile); err != nil {
		t.Fatal(err)
	}
	for id, state := range repo.states {
		state.Source.Slice = UnitAlgorithm + ":json-profile-kmv-v3"
		state.Evidence = []byte("opaque old codec")
		repo.states[id] = state
	}
	g, err = s.Refresh(ctx, testCollection)
	if err != nil || src.reads != 4 || g.Profile.Version != jsonprofile.Version {
		t.Fatal("old unit not rebuilt on same cut", src.reads, g, err)
	}
	f := field(t, g, `$["v"]`)
	if f.Cardinality.InspectedOccurrences != 2 || f.DistinctEstimate != 1 {
		t.Fatal(f)
	}
	if f.Examples == nil || f.Examples.InspectedOccurrences != 2 || len(f.Examples.JSON) != 1 {
		t.Fatal("upgrade lost examples", f.Examples)
	}
	for _, state := range repo.states {
		if state.Source.Slice != UnitEvidenceSlice || !state.Done || state.Revision != 2 {
			t.Fatal("unit upgrade not persisted", state)
		}
	}
}
