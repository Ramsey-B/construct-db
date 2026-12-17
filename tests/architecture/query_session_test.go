package architecture

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func evidenceField(t *testing.T, e authority.ScopeEvidence, path string) string {
	t.Helper()
	for _, f := range e.Fields {
		if f.Path == path {
			return f.FieldID
		}
	}
	t.Fatal("missing field", path)
	return ""
}

func TestAuthorityQuerySession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	inputs := []records.Input{}
	deviceIDs, userIDs := []string{}, []string{}
	for i := 0; i < 8; i++ {
		d, u := fmt.Sprintf("device-%d", i), fmt.Sprintf("user-%d", i)
		deviceIDs = append(deviceIDs, d)
		userIDs = append(userIDs, u)
		inputs = append(inputs, put(d, fmt.Sprintf(`{"account":"a%d","owner":"p%d","status":"active","readings":[null,{"value":0.123456789123456781},{"value":0.123456789123456782}]}`, i/4, i%4)), put(u, fmt.Sprintf(`{"account":"a%d","id":"p%d","status":"active"}`, i/4, i%4)))
	}
	for _, tenant := range []string{"a", "b"} {
		mustWrite(t, ctx, f.s, tenant, inputs, false, "seed")
		drain(t, ctx, p, tenant)
	}
	reader := openLake(t, ctx, f.binding, false)
	q, err := authority.OpenQuerySession(ctx, reader, "a", authority.DefaultQueryBudget())
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	devices, err := q.Inspect(deviceIDs)
	if err != nil {
		t.Fatal(err)
	}
	users, err := q.Inspect(userIDs)
	if err != nil {
		t.Fatal(err)
	}
	if devices.Kind != "explicit_record_set" || devices.CollectionCoverageKnown || !devices.Complete || len(devices.MissingIDs) > 0 {
		t.Fatal(devices)
	}
	value := evidenceField(t, devices, `$["readings"][*]["value"]`)
	var parent string
	for _, field := range devices.Fields {
		if field.FieldID == value {
			parent = field.ParentArrayID
		}
	}
	if parent != evidenceField(t, devices, `$["readings"]`) {
		t.Fatal("lost array parent", parent)
	}
	want := []authority.NumericMatch{}
	for _, id := range deviceIDs {
		want = append(want, authority.NumericMatch{ID: id, Revision: 1, Ordinals: []int{1}})
	}
	got, err := q.NumericMatches(devices.ID, value, "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	usage := q.Usage()
	if usage.Projections != 1 {
		t.Fatal("projection not materialized", usage)
	}
	got, err = q.NumericMatches(devices.ID, value, "lt", "0.123456789123456782")
	after := q.Usage()
	if err != nil || !reflect.DeepEqual(got, want) || after.Projections != 1 || after.WorkBytes != usage.WorkBytes || after.ProjectionBytes != usage.ProjectionBytes {
		t.Fatal("projection not reused", got, usage, after, err)
	}
	owner, uid := evidenceField(t, devices, `$["owner"]`), evidenceField(t, users, `$["id"]`)
	assessment, err := q.AssessKeys(devices.ID, users.ID, [][2]string{{owner, uid}})
	if err != nil || assessment.Status != "ambiguous" || assessment.Executable {
		t.Fatal(assessment, err)
	}
	assessment, err = q.AssessKeys(devices.ID, users.ID, [][2]string{{evidenceField(t, devices, `$["account"]`), evidenceField(t, users, `$["account"]`)}, {owner, uid}})
	if err != nil || assessment.Status != "candidate" || assessment.MatchedRecords != 8 || assessment.Executable {
		t.Fatal(assessment, err)
	}
	// Returned evidence must not give callers write access to cached field paths.
	assessment.Keys[0].Left[0].Key = "tampered"
	devices.Fields[0].Segments = append(devices.Fields[0].Segments, records.Segment{Key: "tampered"})
	unchanged, err := q.AssessKeys(devices.ID, users.ID, [][2]string{{evidenceField(t, devices, `$["account"]`), evidenceField(t, users, `$["account"]`)}, {owner, uid}})
	if err != nil || unchanged.Status != "candidate" {
		t.Fatal("caller mutated internal evidence", unchanged, err)
	}
	status, err := q.AssessKeys(devices.ID, users.ID, [][2]string{{evidenceField(t, devices, `$["status"]`), evidenceField(t, users, `$["status"]`)}})
	if err != nil || status.Status == "candidate" || status.Executable {
		t.Fatal("status promoted to a key", status, err)
	}
	// External mutation must not change either cached projections or metadata.
	mustWrite(t, ctx, f.s, "a", []records.Input{put("device-0", `{"readings":[{"value":7}]}`)}, false, "replace")
	mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "device-1"}}, true, "delete")
	drain(t, ctx, p, "a")
	got, err = q.NumericMatches(devices.ID, value, "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("pinned projection changed", got, err)
	}
	q.Close()
	// Temporary materialization must disappear; it never writes lake tables.
	var temps int
	if err := reader.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_tables() WHERE temporary AND table_name LIKE 'query_numeric_%'").Scan(&temps); err != nil || temps != 0 {
		t.Fatal("projection leaked after close", temps, err)
	}
	fresh, err := authority.OpenQuerySession(ctx, reader, "a", authority.DefaultQueryBudget())
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	current, err := fresh.Inspect(deviceIDs)
	if err != nil || current.Snapshot == devices.Snapshot || !reflect.DeepEqual(current.MissingIDs, []string{"device-1"}) {
		t.Fatal(current, err)
	}
	if got, err := fresh.NumericMatches(current.ID, evidenceField(t, current, `$["readings"][*]["value"]`), "eq", "0.123456789123456781"); err == nil || got != nil {
		t.Fatal("missing record converted to negative evidence", got, err)
	}
	fresh.Close()
	other, err := authority.OpenQuerySession(ctx, reader, "b", authority.DefaultQueryBudget())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	otherScope, err := other.Inspect(deviceIDs)
	if err != nil {
		t.Fatal(err)
	}
	got, err = other.NumericMatches(otherScope.ID, evidenceField(t, otherScope, `$["readings"][*]["value"]`), "eq", "0.123456789123456781")
	if err != nil || !reflect.DeepEqual(got, want) || otherScope.ID == devices.ID {
		t.Fatal("tenant scope leaked", got, err)
	}
	t.Log("QUERY_SESSION_RESULT inferred_fields=true scoped_relationship_evidence=true automatic_temporary_projection_reuse=true snapshot_tenant_delete_checks=true; no executable inferred joins or durable projection promotion")
}

func TestAuthorityQuerySessionBudgets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("one", `{"n":1,"other":2}`), put("two", `{"n":2}`)}, false, "seed")
	drain(t, ctx, p, "a")
	reader := openLake(t, ctx, f.binding, false)
	for _, kind := range []string{"records", "raw", "work", "cells", "operations", "results", "projections", "projection_bytes", "scopes"} {
		t.Run(kind, func(t *testing.T) {
			b := authority.DefaultQueryBudget()
			switch kind {
			case "records":
				b.Records = 1
			case "work":
				b.WorkBytes = len(`{"n":1,"other":2}`)
			case "operations":
				b.Operations = 1
			case "results":
				b.ResultBytes = 1
			case "projections":
				b.Projections = 1
			case "raw":
				b.RawBytes = len(`{"n":1,"other":2}`)
			case "cells":
				b.Cells = 3
			case "projection_bytes":
				b.ProjectionBytes = 1
			case "scopes":
				b.Scopes = 1
			}
			q, err := authority.OpenQuerySession(ctx, reader, "a", b)
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			e, err := q.Inspect([]string{"one"})
			if kind == "results" {
				if !errors.Is(err, authority.ErrQueryBudget) {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "records", "raw", "scopes":
				_, err = q.Inspect([]string{"two"})
			case "operations":
				_, err = q.Inspect([]string{"one"})
			case "work", "cells", "projection_bytes":
				_, err = q.NumericMatches(e.ID, evidenceField(t, e, `$["n"]`), "eq", "1")
			case "projections":
				_, err = q.NumericMatches(e.ID, evidenceField(t, e, `$["n"]`), "eq", "1")
				if err != nil {
					t.Fatal(err)
				}
				_, err = q.NumericMatches(e.ID, evidenceField(t, e, `$["other"]`), "eq", "2")
			}
			if !errors.Is(err, authority.ErrQueryBudget) {
				t.Fatal("per-step calls escaped shared budget", err)
			}
			if _, err = q.Inspect([]string{"one"}); !errors.Is(err, authority.ErrQueryBudget) {
				t.Fatal("cache bypassed exhausted budget", err)
			}
		})
	}
	t.Run("concurrent_calls", func(t *testing.T) {
		b := authority.DefaultQueryBudget()
		b.Operations = 2
		q, err := authority.OpenQuerySession(ctx, reader, "a", b)
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		if _, err := q.Inspect([]string{"one"}); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		results := make(chan error, 12)
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); _, err := q.Inspect([]string{"one"}); results <- err }()
		}
		wg.Wait()
		close(results)
		successes := 0
		for err := range results {
			if err == nil {
				successes++
			} else if !errors.Is(err, authority.ErrQueryBudget) {
				t.Fatal(err)
			}
		}
		if successes != 1 {
			t.Fatal("concurrent calls bypassed operation budget", successes)
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		work, stop := context.WithCancel(ctx)
		defer stop()
		q, err := authority.OpenQuerySession(work, reader, "a", authority.DefaultQueryBudget())
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		if _, err := q.Inspect([]string{"one"}); err != nil {
			t.Fatal(err)
		}
		stop()
		if _, err := q.Inspect([]string{"one"}); !errors.Is(err, context.Canceled) {
			t.Fatal("cached evidence bypassed cancellation", err)
		}
	})
}

func TestAuthorityQuerySessionUnsafeNumbers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("one", `{"unsafe":1e-19,"good":7}`)}, false, "seed")
	drain(t, ctx, p, "a")
	q, err := authority.OpenQuerySession(ctx, f.lake, "a", authority.DefaultQueryBudget())
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	e, err := q.Inspect([]string{"one"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["unsafe"]`), "gt", "0"); got != nil || !errors.Is(err, records.ErrExactNumericRange) {
		t.Fatal("unsafe field executed", got, err)
	}
	if q.Usage().Projections != 0 {
		t.Fatal("unsafe projection materialized")
	}
	if got, err := q.NumericMatches(e.ID, evidenceField(t, e, `$["good"]`), "eq", "7"); err != nil || len(got) != 1 {
		t.Fatal("unrelated field poisoned", got, err)
	}
}
