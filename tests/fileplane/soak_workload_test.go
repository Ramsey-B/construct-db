package fileplane

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"
)

func opaque(kind string, n int) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s/%d", kind, n))))
}
func soakBody(request int, kind, owner string, fanout int) string {
	item := `{"label":"tool","version":"1","price":1.25}`
	return fmt.Sprintf(`{"kind":%q,"account":"acct","owner":%q,"padding":%q,"items":[%s]}`, kind, owner, opaque(kind, request), strings.TrimSuffix(strings.Repeat(item+",", fanout), ","))
}

// Same offered record count/cadence/fanout shape as the SQL soak. Keys are
// opaque hashes and the replacement rotates through background records instead
// of repeatedly overwriting one ordered key. This is NOT a controlled A/B.
func soakMutations(request int) []Mutation {
	revision := int64(request + 10)
	fanout := 2
	if request%5 == 0 {
		fanout = 32
	}
	out := []Mutation{{"a", opaque("background", (request*7919)%8192), revision, soakBody(request, "replacement", opaque("owner", 0), 1+request%2), false}, {"a", opaque("delete", 0), revision, "", true}}
	for i := 0; i < 126; i++ {
		out = append(out, Mutation{"a", opaque("generated", request*126+i), revision, soakBody(request, "generated", opaque("owner", i%4), fanout), false})
	}
	return out
}
func soakSeed() []Mutation {
	out := make([]Mutation, 0, 8199)
	for i := 0; i < 8192; i++ {
		out = append(out, Mutation{"a", opaque("background", i), 1, `{"varied":{"active":true},"items":[]}`, false})
	}
	for i := 0; i < 4; i++ {
		out = append(out, Mutation{"a", opaque("owner", i), 1, fmt.Sprintf(`{"account":"acct","user_id":%q,"department":%q,"items":[]}`, opaque("owner", i), fmt.Sprintf("d%d", i)), false})
	}
	out = append(out, Mutation{"a", opaque("delete", 0), 1, soakBody(0, "delete", opaque("owner", 0), 1), false}, Mutation{"b", opaque("background", 0), 1, `{"items":[{"label":"tool","version":"1","price":99.00}]}`, false})
	return out
}

// Independent scalar oracle, never derived from Iceberg summaries/receipts.
// The reference map is bounded by this test's configured request count, not
// proposed as a production in-memory index.
func soakExpected(state map[key]Mutation) ([][]any, error) {
	var rawA, rawB, itemsA, parentsA, itemsB int
	groups := map[string]map[string]bool{}
	for _, m := range state {
		var d struct {
			Account, Owner string
			Items          []struct{ Label, Version string }
		}
		if err := json.Unmarshal([]byte(m.Body), &d); err != nil {
			return nil, err
		}
		if m.Tenant == "a" {
			rawA++
			itemsA += len(d.Items)
			if len(d.Items) > 0 {
				parentsA++
			}
			if len(d.Items) > 0 && d.Account == "acct" && d.Owner != "" {
				if groups[d.Owner] == nil {
					groups[d.Owner] = map[string]bool{}
				}
				groups[d.Owner][m.ID] = true
			}
		} else if m.Tenant == "b" {
			rawB++
			itemsB += len(d.Items)
		}
	}
	out := [][]any{{"a", rawA, itemsA, parentsA, fmt.Sprintf("%d.%02d", itemsA*125/100, itemsA*125%100)}, {"b", rawB, itemsB, rawB, "99.00"}}
	for i := 0; i < 4; i++ {
		out = append(out, []any{fmt.Sprintf("d%d", i), len(groups[opaque("owner", i)]), 0, 0, ""})
	}
	return out, nil
}

func percentile(v []int64, p int) int64 {
	if len(v) == 0 {
		return 0
	}
	v = append([]int64(nil), v...)
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	return v[(len(v)*p+99)/100-1]
}

// Update only changed keys so the test oracle does not become an O(all data)
// bottleneck in the writer. Cross-checked against the slow independent oracle.
type soakOracle struct {
	rawA, rawB, itemsA, itemsB, parentsA int
	groups                               [4]int
}

func (o *soakOracle) adjust(m Mutation, sign int) error {
	var d struct {
		Account, Owner string
		Items          []json.RawMessage
	}
	if err := json.Unmarshal([]byte(m.Body), &d); err != nil {
		return err
	}
	if m.Tenant == "b" {
		o.rawB += sign
		o.itemsB += sign * len(d.Items)
		return nil
	}
	o.rawA += sign
	o.itemsA += sign * len(d.Items)
	if len(d.Items) > 0 {
		o.parentsA += sign
		if d.Account == "acct" {
			for i := 0; i < 4; i++ {
				if d.Owner == opaque("owner", i) {
					o.groups[i] += sign
				}
			}
		}
	}
	return nil
}
func (o *soakOracle) apply(state map[key]Mutation, changes []Mutation) error {
	for _, m := range changes {
		k := key{m.Tenant, m.ID}
		if old, ok := state[k]; ok {
			if err := o.adjust(old, -1); err != nil {
				return err
			}
		}
		delete(state, k)
		if !m.Delete {
			if err := o.adjust(m, 1); err != nil {
				return err
			}
			state[k] = m
		}
	}
	return nil
}
func (o *soakOracle) rows() [][]any {
	out := [][]any{{"a", o.rawA, o.itemsA, o.parentsA, fmt.Sprintf("%d.%02d", o.itemsA*125/100, o.itemsA*125%100)}, {"b", o.rawB, o.itemsB, o.rawB, "99.00"}}
	for i, n := range o.groups {
		out = append(out, []any{fmt.Sprintf("d%d", i), n, 0, 0, ""})
	}
	return out
}

func TestSoakWorkloadAndIndependentOracle(t *testing.T) {
	state := map[key]Mutation{}
	applyState(state, Plan{Mutations: soakSeed()})
	for _, request := range []int{0, 1, 5, 6} {
		changes := soakMutations(request)
		if len(changes) != 128 {
			t.Fatal("offered work changed")
		}
		p := Plan{Mutations: changes}
		_, raw, items, err := p.rows()
		if err != nil {
			t.Fatal(err)
		}
		fanout := 2
		if request%5 == 0 {
			fanout = 32
		}
		if len(raw) != 127 || len(items) != 126*fanout+1+request%2 {
			t.Fatal("array work shape")
		}
		applyState(state, p)
	}
	want, err := soakExpected(state)
	if err != nil {
		t.Fatal(err)
	}
	if want[0][1] != 8196+4*126 || want[1][2] != 1 {
		t.Fatalf("wrong independent state %v", want)
	}
	if percentile([]int64{4, 1, 3, 2}, 95) != 4 {
		t.Fatal("percentile")
	}
	ref := &soakOracle{}
	copyState := map[key]Mutation{}
	if err := ref.apply(copyState, soakSeed()); err != nil {
		t.Fatal(err)
	}
	for _, r := range []int{0, 1, 5, 6} {
		if err := ref.apply(copyState, soakMutations(r)); err != nil {
			t.Fatal(err)
		}
	}
	a, _ := json.Marshal(ref.rows())
	b, _ := json.Marshal(want)
	if string(a) != string(b) {
		t.Fatal("incremental oracle mismatch")
	}
}

func TestSoakQueueKeepsInFlightCharged(t *testing.T) {
	q := &soakQueue{}
	for i := 0; i < 4; i++ {
		if !q.offer(soakRequest{Index: i, Bytes: 150 << 10, Elements: 4000, Changes: make([]Mutation, 128)}) {
			t.Fatal("unexpected refusal")
		}
	}
	group, done := q.take()
	if done || len(group) != 3 {
		t.Fatal("group byte budget")
	}
	if q.offer(soakRequest{Bytes: 1}) {
		t.Fatal("in-flight work escaped admission bound")
	}
	q.finish(group)
	last, _ := q.take()
	if len(last) != 1 {
		t.Fatal("queue lost last job")
	}
	q.finish(last)
	q.done = true
	if _, done := q.take(); !done {
		t.Fatal("queue did not drain")
	}
}

func TestSoakSummaryKeepsRefusalsAndWindowBoundaries(t *testing.T) {
	var admissions []soakAdmission
	for i := 0; i < 226; i++ {
		admissions = append(admissions, soakAdmission{Index: i, Accepted: i != 75, LateMS: int64(i)})
	}
	// A group crosses a window boundary. Each request keeps its own lag;
	// service time is shared and the read window follows the pinned request.
	publications := []soakPublication{
		{Indices: []int{74, 76}, Bytes: 200, Operations: 256, ServiceMS: 50, LagMS: []int64{90, 60}},
		{Indices: []int{150, 225}, Bytes: 300, Operations: 256, ServiceMS: 70, LagMS: []int64{100, 80}},
	}
	reads := []soakRead{{Index: -1, ElapsedMS: 10}, {Index: 74, ElapsedMS: 20}, {Index: 75, ElapsedMS: 30}, {Index: 149, ElapsedMS: 40}, {Index: 150, ElapsedMS: 50}, {Index: 225, ElapsedMS: 60}}
	summary := soakSummary(admissions, publications, reads, 226, 10*time.Second)
	for field, want := range map[string]int{"accepted": 225, "refused": 1, "published": 4, "operations": 512, "encoded_bytes": 500, "reads": 6} {
		if summary[field] != want {
			t.Fatalf("%s: got %v want %d", field, summary[field], want)
		}
	}
	if summary["all_offered_work_published"] != false || summary["encoded_bytes_per_second_including_drain"] != float64(50) {
		t.Fatal("incomplete work or elapsed-time accounting")
	}
	windows := summary["windows"].([]map[string]any)
	for i, want := range []struct {
		offered, accepted, published int
		lag, read                    int64
	}{
		{75, 75, 1, 90, 20}, {75, 74, 1, 60, 40}, {76, 76, 2, 100, 60},
	} {
		w := windows[i]
		if w["offered"] != want.offered || w["accepted"] != want.accepted || w["published"] != want.published || w["lag_p95_ms"] != want.lag || w["read_p95_ms_by_pinned_request"] != want.read || w["read_count"] != 2 {
			t.Fatalf("window %d: %v", i, w)
		}
	}
}
