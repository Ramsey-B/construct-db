package jsonprofile

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestCardinalityPopulation(t *testing.T) {
	l := DefaultLimits()
	l.ScalarBytes = 8
	p, err := New(parentSource("", "values"), l)
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`[1,1.0,1e0,"1",true,null,{},[],"too-long-to-inspect"]`)); err != nil {
		t.Fatal(err)
	}
	f := field(t, p.Summary(), "$[]")
	c := f.Cardinality
	if f.DistinctEstimate != 3 || !f.DistinctApproximate || f.ValueCoverageComplete || c.EligibleOccurrences != 6 || c.InspectedOccurrences != 5 || c.Retained != 3 || c.Sampled || c.Coverage != "partial" {
		t.Fatal("typed scalar population or inspection coverage", f)
	}
	if c.Algorithm != "kmv-sha256-64-v1" || c.Normalization != "typed-json-scalar-v1" || c.HashBits != 64 || c.Capacity != 128 || c.Population != "inspected_non_null_scalar_values" || c.ErrorModel != "hash_collision_only" {
		t.Fatal(c)
	}
	for _, tt := range []struct {
		raw, coverage       string
		eligible, inspected int64
		estimate            float64
	}{
		{`{"v":null}`, "not_applicable", 0, 0, 0},
		{`{"v":{}}`, "not_applicable", 0, 0, 0},
		{`{"v":[]}`, "not_applicable", 0, 0, 0},
		{`{"v":"too-long-to-inspect"}`, "uninspected", 1, 0, 0},
		{`{"v":123456789}`, "uninspected", 1, 0, 0},
		{`{"v":false}`, "complete", 1, 1, 1},
	} {
		p, _ := New(parentSource("", "values"), l)
		if err = p.Observe([]byte(tt.raw)); err != nil {
			t.Fatal(err)
		}
		f := field(t, p.Summary(), `$["v"]`)
		if f.Cardinality.Coverage != tt.coverage || f.Cardinality.EligibleOccurrences != tt.eligible || f.Cardinality.InspectedOccurrences != tt.inspected || f.DistinctEstimate != tt.estimate {
			t.Fatal(tt.raw, f)
		}
		e, err := p.Evidence("")
		if err != nil {
			t.Fatal(err)
		}
		b, err := e.EncodePrivate()
		if err != nil {
			t.Fatal(err)
		}
		d, err := DecodeEvidence(b)
		if err != nil || !reflect.DeepEqual(d.Summary(), p.Summary()) {
			t.Fatal("codec lost population evidence", err)
		}
		public, _ := json.Marshal(p.Summary())
		if strings.Contains(string(public), "too-long-to-inspect") || strings.Contains(string(public), `"hashes"`) {
			t.Fatal("values or hashes exposed")
		}
	}
}

func TestCardinalityCalibration(t *testing.T) {
	// Gates frozen in ROADMAP before this test was run. This is finite empirical
	// calibration under deterministic SHA256 domains, not a per-field interval.
	const k, trials = 128, 64
	for _, population := range []int{16, 128, 512, 4096} {
		var sum, squares, maxError float64
		for trial := 0; trial < trials; trial++ {
			whole := newSketch(k)
			parts := make([]sketch, 16)
			for i := range parts {
				parts[i] = newSketch(k)
			}
			for i := 0; i < population; i++ {
				h := hashScalar("string", fmt.Sprintf("cardinality-calibration-v1:%d:%d:%d", population, trial, i))
				whole.add(h)
				parts[i%16].add(h)
				// Heavy duplicate skew without changing the distinct population.
				if i%32 == 0 {
					for duplicate := 0; duplicate < 100; duplicate++ {
						parts[(i+duplicate)%16].add(h)
					}
				}
			}
			merged := newSketch(k)
			for i := len(parts) - 1; i >= 0; i-- {
				merged.merge(&parts[i])
			}
			if merged.estimate() != whole.estimate() || merged.sampled != whole.sampled || !reflect.DeepEqual(merged.seen, whole.seen) {
				t.Fatal("order/skew/merge changed distinct evidence", population, trial)
			}
			if population <= k && (whole.sampled || whole.estimate() != float64(population)) {
				t.Fatal("unsampled hash count", population, trial)
			}
			if population > k && (!whole.sampled || len(whole.values) != k) {
				t.Fatal("unbounded or unsampled high-cardinality evidence")
			}
			relative := (whole.estimate() - float64(population)) / float64(population)
			sum += relative
			squares += relative * relative
			maxError = math.Max(maxError, math.Abs(relative))
		}
		bias, rmse := sum/trials, math.Sqrt(squares/trials)
		t.Logf("population=%d capacity=%d trials=%d mean_relative_bias=%.6f relative_rmse=%.6f max_absolute_relative_error=%.6f", population, k, trials, bias, rmse, maxError)
		if math.Abs(bias) > .04 || rmse > .13 || maxError > .40 {
			t.Fatal("frozen calibration tolerance exceeded", population, bias, rmse, maxError)
		}
	}
}

func TestCardinalityEvidenceMerge(t *testing.T) {
	l := DefaultLimits()
	l.ScalarBytes = 8
	children := emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"v":[1,1.0,"1","over-budget"]}`)
	children[1] = evidenceLeaf(t, "1", l, `{"v":[true,null,"over-budget"]}`)
	parent, err := Aggregate(parentSource("", "merged"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	f := field(t, parent.Summary(), `$["v"][]`)
	if f.Cardinality.EligibleOccurrences != 6 || f.Cardinality.InspectedOccurrences != 4 || f.Cardinality.Coverage != "partial" || f.DistinctEstimate != 3 {
		t.Fatal(f)
	}
	// Replacement/deletion recomputes from current children, not sketch subtraction.
	children[0] = evidenceLeaf(t, "0", l, `{"v":["new"]}`)
	children[1] = evidenceLeaf(t, "1", l)
	parent, err = Aggregate(parentSource("", "replacement"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	f = field(t, parent.Summary(), `$["v"][]`)
	if f.Cardinality.EligibleOccurrences != 1 || f.Cardinality.InspectedOccurrences != 1 || f.Cardinality.Coverage != "complete" || f.DistinctEstimate != 1 {
		t.Fatal("retired population survived", f)
	}
}
