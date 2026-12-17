package distributed

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCohortScopeExactGroups(t *testing.T) {
	b := cohortBatch{Changes: []cohortChange{
		{Slice: "s0", Tenant: "a", ID: "x"},
		{Slice: "s1", Tenant: "a", ID: "y"},
		{Slice: "s0", Tenant: "b", ID: "z"},
		{Slice: "s0", Tenant: "a", ID: "quoted'key"},
	}}
	want := "((r.slice='s0' AND r.tenant='a' AND r.id IN ('x','quoted''key')) OR (r.slice='s1' AND r.tenant='a' AND r.id IN ('y')) OR (r.slice='s0' AND r.tenant='b' AND r.id IN ('z')))"
	for i := 0; i < 10; i++ {
		if got := cohortScope(b, "r."); got != want {
			t.Fatal(got)
		}
	}
	if cohortScope(cohortBatch{}, "") != "false" {
		t.Fatal("empty scope must match nothing")
	}
	if scope := cohortScope(cohortFixtureBatch(0, 128), ""); strings.Count(scope, "tenant=") != 4 {
		t.Fatal("scope not factored by exact partition/tenant")
	}
}

func TestCohortBatchBoundsAndCompiler(t *testing.T) {
	for _, size := range []int{8, 128} {
		b := cohortFixtureBatch(3, size)
		if _, err := b.encoded(); err != nil {
			t.Fatal(err)
		}
		job := cohortJob{Seq: 4, Batch: b, Base: map[string]int64{"raw": 1, "items": 2}}
		sql, err := cohortRawSQL("lake.fixture.raw", job)
		if err != nil || !strings.Contains(sql, "t.slice=s.slice") || !strings.Contains(sql, "t.tenant=s.tenant") || !strings.Contains(sql, "BIGINT '5'") || !strings.Contains(sql, "THEN DELETE") {
			t.Fatal(sql, err)
		}
		p := &probe{prefix: "lake.fixture"}
		arr, err := p.cohortArraySQL(job, 3)
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range []string{"FOR VERSION AS OF 2", "FOR VERSION AS OF 3", "FULL OUTER JOIN", "t.ordinal=s.ordinal", "json_parse(r.body)", "THEN DELETE"} {
			if !strings.Contains(arr, part) {
				t.Fatal("missing array guarantee", part)
			}
		}
	}
	b := cohortFixtureBatch(0, 8)
	b.Changes[2].ID = "quoted'identity"
	sql, err := cohortRawSQL("lake.fixture.raw", cohortJob{Seq: 1, Batch: b})
	if err != nil || !strings.Contains(sql, "'quoted''identity'") {
		t.Fatal("identity not escaped", err)
	}
	for _, mutate := range []func(*cohortBatch){
		func(b *cohortBatch) { b.Changes = append(b.Changes, b.Changes[2]); b.Added++ },
		func(b *cohortBatch) { b.Changes[0].Body = "bad JSON" },
		func(b *cohortBatch) { b.Changes[0].Body = strings.Repeat(" ", 4097) },
		func(b *cohortBatch) { b.Changes[0].Slice = "s0';DROP" },
		func(b *cohortBatch) { b.Added++ },
		func(b *cohortBatch) { b.ReplaceElements = 0 },
	} {
		b := cohortFixtureBatch(0, 8)
		mutate(&b)
		if _, err := b.encoded(); err == nil {
			t.Fatal("invalid batch accepted")
		}
	}
	if _, err := cohortFixtureBatch(1, 513).encoded(); err == nil {
		t.Fatal("oversized batch")
	}
}
func TestCohortOracleAndPercentile(t *testing.T) {
	v := map[string]int64{"added": 0, "replace_elements": 2}
	if got := cohortReadExpected(0, v); got != `[[8198,3,"3.75",0,1,0]]` {
		t.Fatal(got)
	}
	v = map[string]int64{"added": 6, "replace_elements": 1}
	if got := cohortReadExpected(1, v); got != `[[8203,13,"16.25",0,0,0]]` {
		t.Fatal(got)
	}
	b := cohortFixtureBatch(0, 128)
	raw, err := b.encoded()
	if err != nil || !json.Valid(raw) {
		t.Fatal(err)
	}
	if len(raw)*cohortQueueLimit > cohortQueueBytes {
		t.Fatal("fixture exceeds pending byte budget")
	}
	if cohortPercentile(nil) != 0 || cohortPercentile([]int64{5, 1, 2}) != 5 {
		t.Fatal("percentile")
	}
}
