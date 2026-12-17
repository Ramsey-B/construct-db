package architecture

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func TestAuthorityReaderGuardQueryBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	items, people := []string{}, []string{}
	inputs := []records.Input{}
	for i := 0; i < 8; i++ {
		d, u := fmt.Sprintf("item-%d", i), fmt.Sprintf("person-%d", i)
		items, people = append(items, d), append(people, u)
		in := put(d, fmt.Sprintf(`{"account":"a%d","owner":"p%d","values":[null,{"n":0.123456789123456781},{"n":0.123456789123456782}]}`, i/4, i%4))
		in.Metadata = []byte(`{"kind":"item"}`)
		inputs = append(inputs, in, put(u, fmt.Sprintf(`{"account":"a%d","id":"p%d"}`, i/4, i%4)))
	}
	mustWrite(t, ctx, f.s, "a", inputs, false, "seed")
	drain(t, ctx, p, "a")
	// Same record identity in another tenant must not change this answer.
	other := put(items[0], `{"values":[{"n":7}]}`)
	other.Metadata = []byte(`{"kind":"item"}`)
	mustWrite(t, ctx, f.s, "b", []records.Input{other}, false, "other-tenant")
	drain(t, ctx, p, "b")
	if err := authority.InitializeReaderGuard(ctx, f.s, 2); err != nil {
		t.Fatal(err)
	}
	g, err := authority.OpenReaderGuard(ctx, f.s, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	// Positive queries now use the real admitted, read-only worker executable.
	// The test binary remains only for intentional protocol-fault injection.
	spec, _ := dedicatedWorker(t, ctx, f)
	query := authority.ReaderQuery{
		Scopes: []authority.ReaderQueryScope{{Alias: "items", Selector: authority.MetadataSelector{"kind": "item"}}, {Alias: "people", IDs: people}},
		Operations: []authority.ReaderQueryOperation{
			{Kind: "numeric_matches", Scope: "items", FieldPath: `$["values"][*]["n"]`, Operator: "eq", Number: exactValue},
			{Kind: "numeric_matches", Scope: "items", FieldPath: `$["values"][*]["n"]`, Operator: "lt", Number: "0.123456789123456782"},
			{Kind: "assess_keys", Scope: "items", RightScope: "people", Keys: [][2]string{{`$["owner"]`, `$["id"]`}}},
			{Kind: "assess_keys", Scope: "items", RightScope: "people", Keys: [][2]string{{`$["account"]`, `$["account"]`}, {`$["owner"]`, `$["id"]`}}},
		},
	}
	got, err := g.RunQuery(ctx, "a", spec, query)
	if err != nil {
		t.Fatal(err)
	}
	want := []authority.NumericMatch{}
	for _, id := range items {
		want = append(want, authority.NumericMatch{ID: id, Revision: 1, Ordinals: []int{1}})
	}
	if len(got.Scopes) != 2 || got.Scopes[0].Snapshot != got.Scopes[1].Snapshot || !got.Scopes[0].PublishedSelectionComplete || got.Scopes[0].CollectionCoverageKnown || got.Usage.Projections != 1 {
		t.Fatal("snapshot, scope or projection evidence lost", got)
	}
	for _, i := range []int{0, 1} {
		if !reflect.DeepEqual(got.Operations[i].Matches, want) {
			t.Fatal("exact array evidence changed", got.Operations[i])
		}
	}
	if got.Operations[2].Assessment.Status != "ambiguous" || got.Operations[3].Assessment.Status != "candidate" || got.Operations[3].Assessment.MatchedRecords != 8 || got.Operations[3].Assessment.Executable {
		t.Fatal("relationship evidence changed", got.Operations)
	}
	assertEmpty := func() {
		t.Helper()
		d, err := g.BeginDrain(ctx)
		if err != nil {
			t.Fatal(err)
		}
		status, err := g.DrainStatus(ctx, d)
		if err != nil || !status.Quiescent || status.Registered != 0 {
			t.Fatal("worker protection leaked", status, err)
		}
		if err = g.EndDrain(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	assertEmpty()
	otherQuery := authority.ReaderQuery{Scopes: query.Scopes[:1], Operations: query.Operations[:1]}
	otherResult, err := g.RunQuery(ctx, "b", spec, otherQuery)
	if err != nil || otherResult.Scopes[0].Records != 1 || len(otherResult.Operations[0].Matches) != 0 || otherResult.Scopes[0].Snapshot == got.Scopes[0].Snapshot {
		t.Fatal("tenant separation failed", otherResult, err)
	}
	assertEmpty()
	for _, role := range []string{"query-malformed", "query-overflow", "query-stderr", "query-failed-exit", "query-budget", "query-wrong-hash"} {
		t.Run(role, func(t *testing.T) {
			bad := guardSpec(t, f.binding, "", role, f.ns)
			bad.Args = []string{"-test.run=^TestAuthorityGuardReaderProcess$"}
			result, err := g.RunQuery(ctx, "a", bad, query)
			if err == nil || !reflect.DeepEqual(result, authority.ReaderQueryResult{}) {
				t.Fatal("partial or failed output escaped", result, err)
			}
			if (role == "query-overflow" || role == "query-stderr") && !errors.Is(err, authority.ErrReaderOutputLimit) {
				t.Fatal(err)
			}
			if role == "query-wrong-hash" && !errors.Is(err, authority.ErrReaderProtocol) {
				t.Fatal(err)
			}
			if strings.Contains(err.Error(), "incomplete") {
				t.Fatal("raw output leaked")
			}
			assertEmpty()
		})
	}
	badQuery := query
	badQuery.Operations = append([]authority.ReaderQueryOperation{}, query.Operations...)
	badQuery.Operations = append(badQuery.Operations, authority.ReaderQueryOperation{Kind: "numeric_matches", Scope: "items", FieldPath: `$["unknown"]`, Operator: "eq", Number: "1"})
	if result, err := g.RunQuery(ctx, "a", spec, badQuery); err == nil || !reflect.DeepEqual(result, authority.ReaderQueryResult{}) {
		t.Fatal("late failure returned earlier results", result, err)
	}
	assertEmpty()
	// A worker attached to an existing different domain must fail even when
	// that domain contains exactly the same requested records and metadata.
	wrongDomain := authorityFixture(t, ctx, authority.DefaultLimits())
	wrongPublisher := publisher(t, ctx, wrongDomain)
	mustWrite(t, ctx, wrongDomain.s, "a", inputs, false, "seed")
	drain(t, ctx, wrongPublisher, "a")
	wrongSpec := guardSpec(t, wrongDomain.binding, "", "query", f.ns)
	wrongSpec.Args = []string{"-test.run=^TestAuthorityGuardReaderProcess$"}
	if result, err := g.RunQuery(ctx, "a", wrongSpec, query); err == nil || !reflect.DeepEqual(result, authority.ReaderQueryResult{}) {
		t.Fatal("wrong attached domain accepted", result, err)
	}
	assertEmpty()
	// A later worker opens a fresh snapshot and cannot return deleted/replaced data.
	mustWrite(t, ctx, f.s, "a", []records.Input{put(items[0], `{"values":[{"n":7}]}`)}, false, "replace")
	mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: items[1]}}, true, "delete")
	drain(t, ctx, p, "a")
	fresh, err := g.RunQuery(ctx, "a", spec, query)
	if err != nil || fresh.Scopes[0].Snapshot == got.Scopes[0].Snapshot || !reflect.DeepEqual(fresh.Operations[0].Matches, want[2:]) {
		t.Fatal("fresh worker returned stale data", fresh, err)
	}
	assertEmpty()
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := g.RunQuery(ctx, "a", spec, query); !errors.Is(err, authority.ErrReaderAdmissionClosed) || !reflect.DeepEqual(result, authority.ReaderQueryResult{}) {
		t.Fatal("drain bypass", result, err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	t.Log("GUARDED_QUERY_RESULT typed_batch=true tenant_snapshot_evidence=true exact_array_ordinals=true compound_candidates_non_executable=true projection_reuse=true output_fail_closed=true; opt-in boundary, not all-path enforcement or physical GC")
}
