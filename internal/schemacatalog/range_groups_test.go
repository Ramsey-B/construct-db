package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type groupTestRepository struct {
	RangeRepository
	states    map[string]RangeUnit
	leafReads int
}

func (r *groupTestRepository) LoadRangeUnit(_ context.Context, _ jsonprofile.Collection, id string, _ jsonprofile.FieldRange) (RangeUnit, error) {
	state, ok := r.states[id]
	if !ok || len(state.Source.Snapshot) == 64 {
		r.leafReads++
	}
	if !ok {
		return state, ErrNotFound
	}
	return state, nil
}

func (r *groupTestRepository) SaveRangeUnit(_ context.Context, id string, revision int64, state RangeUnit) error {
	if r.states[id].Revision != revision {
		return ErrConflict
	}
	state.Revision = revision + 1
	// Model a restart by retaining only the durable evidence.
	state.Checkpoint = nil
	r.states[id] = state
	return nil
}

func TestRangeGroupReplacementReusesUnchangedEvidence(t *testing.T) {
	ctx := context.Background()
	const stride = 8192 // physical source unit IDs can encode aligned row offsets
	for _, population := range []int{64, 256} {
		t.Run(fmt.Sprint(population), func(t *testing.T) {
			src := &unitSource{docs: make(map[int][]InferenceRecord), revision: 1}
			for id := 1; id <= population; id++ {
				src.docs[id*stride] = []InferenceRecord{{
					ID:  fmt.Sprintf("record-%05d", id*stride),
					Raw: []byte(fmt.Sprintf(`{"number":%d,"array":[{"name":"item-%d"}],"optional":null}`, id, id%23)),
				}}
			}
			service := &Service{limits: jsonprofile.DefaultLimits()}
			repo := &groupTestRepository{states: make(map[string]RangeUnit)}
			refresh := func() int {
				t.Helper()
				raw, err := src.Open(ctx, testCollection)
				if err != nil {
					t.Fatal(err)
				}
				snap := raw.(*unitSnapshot)
				proof, err := NewRangeContributions(snap.parts)
				if err != nil {
					t.Fatal(err)
				}
				inv := sliceUnitInventory{snap.parts, proof}
				part := jsonprofile.FieldRange{}
				timing := newRangeTimer(WithRangeObserver(ctx, func(RangeTiming) {}))
				var merged *jsonprofile.Evidence
				for at := 0; at < inv.Count(); {
					group, err := readRangeGroup(ctx, inv, at)
					if err != nil {
						t.Fatal(err)
					}
					var result *jsonprofile.Evidence
					for turn := 0; turn <= len(group); turn++ {
						pages := 0
						result, err = service.profileRangeGroup(ctx, snap, repo, testCollection, part, group, &pages, timing)
						if !errors.Is(err, ErrPending) {
							break
						}
					}
					if err != nil {
						t.Fatal(err)
					}
					at += len(group)
					input := []*jsonprofile.Evidence{result}
					if merged != nil {
						input = append(input, merged)
					}
					identity := jsonprofile.Source{Collection: testCollection, Slice: RangeUnitSlice, Snapshot: fmt.Sprintf("prefix:%d", at)}
					merged, err = jsonprofile.MergeLeafSources(identity, "", input)
					if err != nil {
						t.Fatal(err)
					}
				}
				want, err := jsonprofile.NewRange(merged.Header().Source, service.limits, part)
				if err != nil {
					t.Fatal(err)
				}
				for _, unit := range snap.parts {
					for _, record := range snap.records[unit.ID] {
						if err := want.Observe(record.Raw); err != nil {
							t.Fatal(err)
						}
					}
				}
				exact, err := want.Evidence("")
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(merged.SummaryWithExamples(), exact.SummaryWithExamples()) ||
					!reflect.DeepEqual(merged.DiscoverySignatures(), exact.DiscoverySignatures()) {
					t.Fatal("grouped schema evidence differs from independent raw profile")
				}
				return timing.ReusedGroups
			}

			refresh()
			src.revision++
			src.docs[2*stride][0].Raw = []byte(`{"transientAfterReplace":true,"number":"changed"}`)
			delete(src.docs, 3*stride)
			src.docs[3*stride+stride/2] = []InferenceRecord{{ID: "new", Raw: []byte(`{"added":"new"}`)}}
			repo.leafReads = 0
			src.reads = 0
			reused := refresh()
			if reused == 0 || src.reads != 2 || repo.leafReads > 2*RangeGroupUnits {
				t.Fatalf("two changed records read %d raw rows and %d leaf states across %d units", src.reads, repo.leafReads, population)
			}
			t.Logf("%d units: %d raw rows and %d leaf states read, %d groups reused", population, src.reads, repo.leafReads, reused)
		})
	}
}
