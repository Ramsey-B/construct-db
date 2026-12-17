package relationshipsketch

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"sync"
	"testing"
)

var testField = Field{"tenant", "sources", `$["ref"]`, "integer"}

func build(t *testing.T, field Field, capacity int, values ...int) *Sketch {
	t.Helper()
	s, err := New(field, capacity)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range values {
		observe(t, s, v)
	}
	return s
}
func observe(t *testing.T, s *Sketch, value int) {
	t.Helper()
	if err := s.Observe(strconv.Itoa(value)); err != nil {
		t.Fatal(err)
	}
}
func equivalent(t *testing.T, a, b *Sketch) {
	t.Helper()
	if a.field != b.field || a.capacity != b.capacity || a.observed != b.observed || !reflect.DeepEqual(a.cutoff, b.cutoff) || !reflect.DeepEqual(a.counts, b.counts) {
		t.Fatalf("summaries differ: %+v %+v", a.Stats(), b.Stats())
	}
	if len(a.values) != len(a.counts) || len(a.values) > a.capacity {
		t.Fatal("retention bound")
	}
	for _, h := range a.values {
		if !below(h, a.cutoff) || a.counts[h] == 0 {
			t.Fatal("invalid retained hash")
		}
	}
}

func TestOrderAndPartitionInvariance(t *testing.T) {
	const n, partitions, capacity = 20000, 16, 128
	forward, reverse := build(t, testField, capacity), build(t, testField, capacity)
	tree, err := NewTree(testField, capacity, partitions, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	parts := make([]*Sketch, partitions)
	for i := range parts {
		parts[i] = build(t, testField, capacity)
	}
	for i := 0; i < n; i++ {
		observe(t, forward, i%3000)
		observe(t, reverse, (n-i-1)%3000)
		observe(t, parts[i%partitions], i%3000)
	}
	for i := partitions - 1; i >= 0; i-- {
		if _, err := tree.Replace(i, 1, parts[i]); err != nil {
			t.Fatal(err)
		}
	}
	merged, _, err := tree.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	equivalent(t, forward, reverse)
	equivalent(t, forward, merged)
	if !merged.Stats().Sampled || merged.Stats().Retained != capacity {
		t.Fatal(merged.Stats())
	}
}

func TestCoordinatedRecallAndSupport(t *testing.T) {
	var rows []map[string]any
	for _, n := range []int{1000, 10000, 100000} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			left := build(t, testField, 256)
			rightField := testField
			rightField.Collection, rightField.Path = "targets", `$["key"]`
			right := build(t, rightField, 256)
			for i := 0; i < n; i++ {
				observe(t, left, i)
				observe(t, right, n-i-1)
			}
			evidence, err := Compare(left, right, 8)
			if err != nil || evidence.Exact || !evidence.EnoughSamples || evidence.MatchedDistinct != 256 || evidence.LeftContainment == nil || *evidence.LeftContainment != 1 || *evidence.RightUniqueness != 1 {
				t.Fatal(evidence, err)
			}
			// ID-prefix order puts 0..127 on one side and n-128..n-1
			// on the other. The populations are identical, prefixes disjoint.
			rows = append(rows, map[string]any{"distinct_per_side": n, "old_prefix_matches": 0, "retained_per_side": left.Stats().Retained, "shared_sample_matches": evidence.MatchedDistinct, "sample_containment": *evidence.LeftContainment})
		})
	}
	// A real subset with extreme population-size skew can have too few hashes
	// below the larger population's cutoff. This MUST NOT become "no join".
	large, small := build(t, testField, 256), build(t, testField, 256)
	for i := 0; i < 100000; i++ {
		observe(t, large, i)
		if i < 16 {
			observe(t, small, i)
		}
	}
	skew, err := Compare(small, large, 8)
	if err != nil || skew.Exact || skew.EnoughSamples || skew.LeftDistinct >= 8 {
		t.Fatal(skew, err)
	}
	t.Logf("SKEW_EVIDENCE left_samples=%d right_samples=%d matches=%d enough=false", skew.LeftDistinct, skew.RightDistinct, skew.MatchedDistinct)
	if path := os.Getenv("RELATIONSHIP_SKETCH_REPORT"); path != "" {
		report := map[string]any{"profile": "coordinated-relationship-sketch-core-v1", "growth": rows, "skew": skew, "native_worker_integrated": false, "production_qualified": false, "model_calls": 0}
		encoded, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(encoded, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestExactEvidenceAndDomains(t *testing.T) {
	a, b := build(t, testField, 64), build(t, testField, 64)
	for i := 0; i < 16; i++ {
		observe(t, a, i)
		observe(t, a, i)
		observe(t, b, i)
	}
	e, err := Compare(a, b, 8)
	if err != nil || !e.Exact || e.LeftOccurrences != 32 || e.MatchedDistinct != 16 || *e.LeftContainment != 1 || *e.RightUniqueness != 1 {
		t.Fatal(e, err)
	}
	observe(t, b, 0)
	e, _ = Compare(a, b, 8)
	if *e.RightUniqueness != 16.0/17.0 {
		t.Fatal("duplicate key hidden", e)
	}
	for _, field := range []Field{{"other-tenant", "sources", "ref", "integer"}, {"tenant", "sources", "ref", "string"}} {
		other := build(t, field, 64, 1)
		if _, err := Compare(a, other, 8); !errors.Is(err, ErrDomain) {
			t.Fatal("cross-domain comparison", err)
		}
		if _, err := merge(a, other); !errors.Is(err, ErrDomain) {
			t.Fatal("cross-field merge", err)
		}
	}
	status, _ := New(Field{"tenant", "sources", "status", "string"}, 64)
	for i := 0; i < 100; i++ {
		if err := status.Observe("active"); err != nil {
			t.Fatal(err)
		}
	}
	e, _ = Compare(status, status, 8)
	if e.EnoughSamples || *e.RightUniqueness != 0.01 {
		t.Fatal("low cardinality status gained support", e)
	}
	for _, field := range []Field{{}, {"tenant", "c", "p", "boolean"}, {"tenant", "c", "p", "number"}} {
		if _, err := New(field, 64); !errors.Is(err, ErrConfig) {
			t.Fatal(err)
		}
	}
	for _, value := range []string{"", "1.2", "01", "true", "9223372036854775808"} {
		before := a.clone()
		if err := a.Observe(value); !errors.Is(err, ErrValue) {
			t.Fatal(value, err)
		}
		equivalent(t, a, before)
	}
	empty := build(t, testField, 64)
	e, _ = Compare(empty, empty, 8)
	if e.EnoughSamples || e.LeftContainment != nil || e.RightUniqueness != nil {
		t.Fatal("empty sample treated as zero probability", e)
	}
}

func TestDirectionalOverlapAndUnequalBudgets(t *testing.T) {
	left, right := build(t, testField, 64), build(t, testField, 64)
	for i := 0; i < 32; i++ {
		observe(t, right, i)
		if i < 16 {
			observe(t, left, i)
		}
	}
	e, err := Compare(left, right, 8)
	if err != nil || !e.Exact || *e.LeftContainment != 1 || *e.RightContainment != 0.5 {
		t.Fatal(e, err)
	}
	// Comparing independently retained sets directly would understate overlap.
	// Both sides must first use the smaller common hash cutoff.
	small, large := build(t, testField, 16), build(t, testField, 128)
	for i := 0; i < 1000; i++ {
		observe(t, small, i)
		observe(t, large, i)
	}
	e, err = Compare(small, large, 8)
	if err != nil || e.Exact || e.LeftDistinct != 16 || e.RightDistinct != 16 || e.MatchedDistinct != 16 || *e.RightContainment != 1 {
		t.Fatal(e, err)
	}
	if _, err := merge(small, large); !errors.Is(err, ErrDomain) {
		t.Fatal("unequal merge budgets accepted", err)
	}
	otherField := testField
	otherField.Collection = "other"
	other := build(t, otherField, 64, 1)
	if _, err := Compare(left, other, 8); err != nil {
		t.Fatal("cross-field comparison refused", err)
	}
	if _, err := merge(left, other); !errors.Is(err, ErrDomain) {
		t.Fatal("different field populations merged", err)
	}
}

func TestPartitionReplacementAndFencing(t *testing.T) {
	tree, err := NewTree(testField, 32, 4, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Snapshot(); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	parts := make([]*Sketch, 4)
	for p := range parts {
		parts[p] = build(t, testField, 32)
		for i := 0; i < 1000; i++ {
			observe(t, parts[p], p*1000+i)
		}
		if nodes, err := tree.Replace(p, 1, parts[p]); err != nil || nodes != 3 {
			t.Fatal(nodes, err)
		}
	}
	before, generations, err := tree.Snapshot()
	if err != nil || before.observed != 4000 {
		t.Fatal(err)
	}
	generations[0] = 100        // caller must not mutate the tree's manifest
	observe(t, parts[0], 99999) // nor its published leaf
	unchanged, versions, _ := tree.Snapshot()
	equivalent(t, before, unchanged)
	if versions[0] != 1 {
		t.Fatal("manifest alias")
	}
	if err := tree.Invalidate(0, 3); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Snapshot(); !errors.Is(err, ErrIncomplete) {
		t.Fatal("stale evidence served", err)
	}
	if _, err := tree.Replace(0, 2, parts[0]); !errors.Is(err, ErrGeneration) {
		t.Fatal("stale rebuild published", err)
	}
	if err := tree.Invalidate(0, 2); !errors.Is(err, ErrGeneration) {
		t.Fatal(err)
	}
	empty := build(t, testField, 32)
	if nodes, err := tree.Replace(0, 3, empty); err != nil || nodes != 3 {
		t.Fatal(nodes, err)
	}
	expected := build(t, testField, 32)
	for i := 1000; i < 4000; i++ {
		observe(t, expected, i)
	}
	after, versions, err := tree.Snapshot()
	if err != nil || versions[0] != 3 {
		t.Fatal(err)
	}
	equivalent(t, after, expected) // refill values absent from old root sample
	if before.observed != 4000 {
		t.Fatal("old snapshot mutated")
	}
	if _, err := tree.Replace(0, 3, parts[0]); !errors.Is(err, ErrGeneration) {
		t.Fatal("generation replay accepted", err)
	}
	if err := tree.Invalidate(0, 3); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tree.Snapshot(); err != nil {
		t.Fatal("idempotent generation invalidated current result", err)
	}
}

func TestRandomReplacementsMatchFullRebuild(t *testing.T) {
	// Fixed seeds make failures replayable. The oracle rebuilds ALL current
	// occurrences, rather than deriving expectations from the merge tree.
	for _, partitions := range []int{3, 5, 8} {
		t.Run(strconv.Itoa(partitions), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(partitions)))
			tree, err := NewTree(testField, 16, partitions, 4096)
			if err != nil {
				t.Fatal(err)
			}
			current := make([][]int, partitions)
			generations := make([]uint64, partitions)
			for p := 0; p < partitions; p++ {
				generations[p] = 1
				if _, err := tree.Replace(p, 1, build(t, testField, 16)); err != nil {
					t.Fatal(err)
				}
			}
			for step := 0; step < 100; step++ {
				p := rng.Intn(partitions)
				generations[p]++
				current[p] = make([]int, rng.Intn(150))
				for i := range current[p] {
					current[p][i] = rng.Intn(500)
				}
				if err := tree.Invalidate(p, generations[p]); err != nil {
					t.Fatal(err)
				}
				if _, err := tree.Replace(p, generations[p], build(t, testField, 16, current[p]...)); err != nil {
					t.Fatal(err)
				}
				expected := build(t, testField, 16)
				for _, values := range current {
					for _, value := range values {
						observe(t, expected, value)
					}
				}
				actual, manifest, err := tree.Snapshot()
				if err != nil || !reflect.DeepEqual(manifest, generations) {
					t.Fatal(manifest, err)
				}
				equivalent(t, actual, expected)
			}
		})
	}
}

func TestReplacementWorkAndBudget(t *testing.T) {
	for _, partitions := range []int{4, 64, 256} {
		tree, err := NewTree(testField, 32, partitions, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		expected := 1
		for n := tree.base; n > 1; n /= 2 {
			expected++
		}
		nodes, err := tree.Replace(0, 1, build(t, testField, 32, 1))
		if err != nil || nodes != expected {
			t.Fatal(nodes, expected, err)
		}
		t.Logf("REBUILD_WORK partitions=%d nodes=%d max_tree_entries=%d", partitions, nodes, (len(tree.nodes)-1)*32)
	}
	if _, err := NewTree(testField, 256, 64, 100); !errors.Is(err, ErrConfig) {
		t.Fatal("budget ignored")
	}
	if _, err := NewTree(testField, 16, 4097, 1<<20); !errors.Is(err, ErrConfig) {
		t.Fatal("partition limit ignored")
	}
	// Non-power-of-two manifests must not wait for padded, nonexistent leaves.
	tree, _ := NewTree(testField, 16, 3, 128)
	for p := 0; p < 3; p++ {
		if _, err := tree.Replace(p, 1, build(t, testField, 16, p)); err != nil {
			t.Fatal(err)
		}
	}
	if _, versions, err := tree.Snapshot(); err != nil || len(versions) != 3 {
		t.Fatal(versions, err)
	}
}

func TestOverflowPublicationIsAtomic(t *testing.T) {
	tree, _ := NewTree(testField, 16, 2, 128)
	huge := build(t, testField, 16, 1)
	huge.observed = math.MaxUint64
	huge.counts[huge.values[0]] = math.MaxUint64
	if err := huge.Observe("1"); !errors.Is(err, ErrOverflow) {
		t.Fatal(err)
	}
	if _, err := tree.Replace(0, 1, huge); err != nil {
		t.Fatal(err)
	}
	if _, err := tree.Replace(1, 1, build(t, testField, 16)); err != nil {
		t.Fatal(err)
	}
	before, versions, _ := tree.Snapshot()
	if _, err := tree.Replace(1, 2, build(t, testField, 16, 1)); !errors.Is(err, ErrOverflow) {
		t.Fatal(err)
	}
	after, current, err := tree.Snapshot()
	if err != nil || !reflect.DeepEqual(versions, current) {
		t.Fatal("failed publish changed generation", err)
	}
	equivalent(t, before, after)
}

func TestConcurrentReplacementSnapshots(t *testing.T) {
	tree, _ := NewTree(testField, 32, 4, 1024)
	for p := 0; p < 4; p++ {
		if _, err := tree.Replace(p, 1, build(t, testField, 32, p)); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for generation := uint64(2); generation <= 30; generation++ {
				s, _ := New(testField, 32)
				for i := uint64(0); i < generation; i++ {
					if err := s.Observe(strconv.FormatUint(i, 10)); err != nil {
						t.Error(err)
						return
					}
				}
				if err := tree.Invalidate(p, generation); err != nil {
					t.Error(err)
					return
				}
				if _, err := tree.Replace(p, generation, s); err != nil {
					t.Error(err)
					return
				}
				snapshot, versions, err := tree.Snapshot()
				if errors.Is(err, ErrIncomplete) {
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				total := uint64(0)
				for _, version := range versions {
					total += version
				}
				if snapshot.observed != total {
					t.Error("torn evidence/manifest", snapshot.observed, total)
					return
				}
			}
		}(p)
	}
	wg.Wait()
	snapshot, _, err := tree.Snapshot()
	if err != nil || snapshot.observed != 120 {
		t.Fatal(snapshot, err)
	}
}

func ExampleCompare() {
	a, _ := New(Field{"tenant", "devices", "ownerId", "string"}, 256)
	b, _ := New(Field{"tenant", "users", "id", "string"}, 256)
	for i := 0; i < 16; i++ {
		_ = a.Observe(fmt.Sprint(i))
		_ = b.Observe(fmt.Sprint(i))
	}
	evidence, _ := Compare(a, b, 8)
	fmt.Println(evidence.Exact, evidence.EnoughSamples, evidence.MatchedDistinct)
	// Output: true true 16
}
