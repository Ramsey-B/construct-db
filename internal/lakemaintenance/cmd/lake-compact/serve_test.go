package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"jsonstorage/internal/lakemaintenance"
	"strings"
	"testing"
	"time"
)

func TestServe(t *testing.T) {
	q := request{Version: 1, ID: 1, Deadline: time.Now().Add(time.Minute).UnixNano(), Table: "t", Operation: "op", UUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8, Kind: "data", Spec: 2, Bucket: 3}
	var in, out bytes.Buffer
	json.NewEncoder(&in).Encode(q)
	q.ID++
	q.Kind = "bucket-manifests"
	q.Spec = 0
	q.Bucket = 0
	json.NewEncoder(&in).Encode(q)
	calls := 0
	err := serve(&in, &out, lakemaintenance.Config{Catalog: "trusted"}, func(ctx context.Context, c lakemaintenance.Config) (lakemaintenance.Result, error) {
		calls++
		d, _ := ctx.Deadline()
		if time.Until(d) > 10*time.Second || c.Catalog != "trusted" || c.ExpectedSnapshot != 8 {
			t.Fatal("unbounded/unbound", c)
		}
		if calls == 1 && (c.Scope == nil || c.Scope.SpecID != 2 || c.Scope.Bucket != 3 || !c.ScopedCommit || c.Budgets.DataFiles != 2) {
			t.Fatal("data scope/budget")
		}
		if calls == 2 && (c.Scope != nil || c.ScopedCommit) {
			t.Fatal("state leaked")
		}
		return lakemaintenance.Result{After: 9}, errors.New("unknown outcome")
	}, false)
	if err != nil || calls != 2 {
		t.Fatal(calls, err)
	}
	dec := json.NewDecoder(&out)
	for i := 0; i < 2; i++ {
		var r response
		if dec.Decode(&r) != nil || r.OK || r.Error == "" || r.Result.After != 9 {
			t.Fatal("error not explicit", r)
		}
	}
	for _, wire := range []string{strings.Repeat("x", (16<<10)+1), "{\n", `{"Version":2}` + "\n"} {
		err = serve(strings.NewReader(wire), &out, lakemaintenance.Config{}, func(context.Context, lakemaintenance.Config) (lakemaintenance.Result, error) {
			t.Fatal("malformed request executed")
			return lakemaintenance.Result{}, nil
		}, false)
		if err == nil {
			t.Fatal("invalid frame accepted")
		}
	}
}

func TestServeSupersededBaseProof(t *testing.T) {
	for _, cause := range []error{lakemaintenance.ErrBaseSuperseded, lakemaintenance.ErrConflict, lakemaintenance.ErrUnknown} {
		q := request{Version: 6, ID: 1, Deadline: time.Now().Add(time.Minute).UnixNano(), Table: "postings_p", Operation: "op", UUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8, Kind: "data", DataLayout: lakemaintenance.PostingSortedDataLayoutV2}
		var in, out bytes.Buffer
		json.NewEncoder(&in).Encode(q)
		err := serve(&in, &out, lakemaintenance.Config{}, func(context.Context, lakemaintenance.Config) (lakemaintenance.Result, error) {
			return lakemaintenance.Result{}, cause
		}, false)
		var r response
		if err != nil || json.Unmarshal(out.Bytes(), &r) != nil || r.OK || (r.ErrorCode == "base_superseded") != errors.Is(cause, lakemaintenance.ErrBaseSuperseded) {
			t.Fatal(r, err)
		}
	}
}

func TestServeLargerPolicy(t *testing.T) {
	q := request{Version: 2, ID: 1, Deadline: time.Now().Add(time.Minute).UnixNano(), Table: "t", Operation: "op", UUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8, Kind: "data", DataLayout: lakemaintenance.LargerDataLayout}
	var in, out bytes.Buffer
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Kind, q.DataLayout = 2, "manifests", ""
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Version, q.Kind, q.DataLayout = 3, 3, "data", lakemaintenance.LargerDataLayoutV2
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Version, q.DataLayout, q.Table = 4, 4, lakemaintenance.PostingDataLayoutV1, "postings_p"
	q.Deadline = time.Now().Add(3 * time.Minute).UnixNano()
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Version, q.DataLayout = 5, 5, lakemaintenance.PostingSortedDataLayoutV1
	q.Deadline = time.Now().Add(6 * time.Minute).UnixNano()
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Version, q.DataLayout = 6, 6, lakemaintenance.PostingSortedDataLayoutV2
	q.Deadline = time.Now().Add(11 * time.Minute).UnixNano()
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Version, q.DataLayout, q.Table = 7, 7, lakemaintenance.OccurrenceDataLayoutV1, "occurrences"
	json.NewEncoder(&in).Encode(q)
	q.ID, q.Version, q.DataLayout, q.Table = 8, 1, "", "t"
	json.NewEncoder(&in).Encode(q)
	calls := 0
	err := serve(&in, &out, lakemaintenance.Config{}, func(ctx context.Context, c lakemaintenance.Config) (lakemaintenance.Result, error) {
		calls++
		remaining := time.Until(mustDeadline(t, ctx))
		if calls == 1 {
			want, _ := lakemaintenance.DataLayoutBudgets(lakemaintenance.LargerDataLayout)
			if remaining > 10*time.Second || c.DataLayout != lakemaintenance.LargerDataLayout || c.Scope != nil || c.ScopedCommit || c.Budgets != want {
				t.Fatal("larger policy not bounded/unscoped", c)
			}
		} else if calls == 3 {
			want, _ := lakemaintenance.DataLayoutBudgets(lakemaintenance.LargerDataLayoutV2)
			if remaining < 25*time.Second || remaining > 30*time.Second || c.DataLayout != lakemaintenance.LargerDataLayoutV2 || c.Scope != nil || c.ScopedCommit || c.Budgets != want {
				t.Fatal("larger-v2 policy not bounded/unscoped", c)
			}
		} else if calls == 4 {
			want, _ := lakemaintenance.DataLayoutBudgets(lakemaintenance.PostingDataLayoutV1)
			if remaining < 110*time.Second || remaining > 2*time.Minute || c.DataLayout != lakemaintenance.PostingDataLayoutV1 || c.Scope != nil || c.ScopedCommit || c.Budgets != want {
				t.Fatal("posting policy not bounded/unscoped", c, remaining)
			}
		} else if calls == 5 {
			want, _ := lakemaintenance.DataLayoutBudgets(lakemaintenance.PostingSortedDataLayoutV1)
			if remaining < 290*time.Second || remaining > 5*time.Minute || c.DataLayout != lakemaintenance.PostingSortedDataLayoutV1 || c.Scope != nil || c.ScopedCommit || c.Budgets != want {
				t.Fatal("sorted posting policy not bounded/unscoped", c, remaining)
			}
		} else if calls == 6 {
			want, _ := lakemaintenance.DataLayoutBudgets(lakemaintenance.PostingSortedDataLayoutV2)
			if remaining < 590*time.Second || remaining > 10*time.Minute || c.DataLayout != lakemaintenance.PostingSortedDataLayoutV2 || c.Scope != nil || c.ScopedCommit || c.Budgets != want {
				t.Fatal("sorted posting v2 policy not bounded/unscoped", c, remaining)
			}
		} else if calls == 7 {
			want, _ := lakemaintenance.DataLayoutBudgets(lakemaintenance.OccurrenceDataLayoutV1)
			if remaining < 110*time.Second || remaining > 2*time.Minute || c.DataLayout != lakemaintenance.OccurrenceDataLayoutV1 || c.Scope != nil || c.ScopedCommit || c.Budgets != want {
				t.Fatal("occurrence policy", c, remaining)
			}
		} else if c.DataLayout != "" || c.Budgets.InputBytes != lakemaintenance.DefaultBudgets().InputBytes || (calls == 8 && (c.Scope == nil || !c.ScopedCommit || c.Budgets.DataFiles != 2)) {
			t.Fatal("profile leaked across frames", c)
		}
		return lakemaintenance.Result{}, nil
	}, false)
	if err != nil || calls != 8 {
		t.Fatal(calls, err)
	}
	for _, q := range []request{{Version: 1, Kind: "data", DataLayout: "larger-v1"}, {Version: 2, Kind: "data"}, {Version: 2, Kind: "data", DataLayout: "larger-v1", Spec: 1}, {Version: 2, Kind: "data", DataLayout: "larger-v1", Bucket: 1}, {Version: 2, Kind: "manifests", DataLayout: "larger-v1"}, {Version: 3, Kind: "data", DataLayout: "larger-v1"}, {Version: 3, Kind: "data", DataLayout: "larger-v2", Spec: 1}, {Version: 3, Kind: "manifests", DataLayout: ""}, {Version: 4, Kind: "data", DataLayout: "postings-v1", Spec: 1}, {Version: 4, Kind: "data", DataLayout: "larger-v2"}, {Version: 4, Kind: "manifests", DataLayout: "postings-v1"}, {Version: 5, Kind: "data", DataLayout: "postings-sorted-v1", Spec: 1}, {Version: 5, Kind: "data", DataLayout: "postings-v1"}, {Version: 5, Kind: "manifests", DataLayout: "postings-sorted-v1"}, {Version: 6, Kind: "data", DataLayout: "postings-sorted-v2", Spec: 1}, {Version: 6, Kind: "data", DataLayout: "postings-sorted-v1"}} {
		if q.validSpec() {
			t.Fatal("invalid profile", q)
		}
	}
}

func mustDeadline(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	d, ok := ctx.Deadline()
	if !ok {
		t.Fatal("missing deadline")
	}
	return d
}

func TestServeCommitPermit(t *testing.T) {
	q := request{Version: 2, ID: 1, Deadline: time.Now().Add(time.Minute).UnixNano(), Table: "t", Operation: "op",
		UUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8, Kind: "manifests"}
	for _, target := range []uint64{q.ID, q.ID + 1} {
		var in, out bytes.Buffer
		_ = json.NewEncoder(&in).Encode(q)
		_ = json.NewEncoder(&in).Encode(commitPermit{ID: target, Allow: true})
		err := serve(&in, &out, lakemaintenance.Config{}, func(ctx context.Context, c lakemaintenance.Config) (lakemaintenance.Result, error) {
			if c.BeforeCommit == nil {
				t.Fatal("missing parent commit gate")
			}
			return lakemaintenance.Result{}, c.BeforeCommit(ctx, `{"requirements":[],"updates":[]}`)
		}, true)
		dec := json.NewDecoder(&out)
		var exchange commitRequest
		var final response
		if err != nil || dec.Decode(&exchange) != nil || !exchange.Commit || exchange.Request != q ||
			dec.Decode(&final) != nil || final.OK != (target == q.ID) {
			t.Fatal("invalid permit exchange", target, exchange, final, err)
		}
	}
}

func TestServeOnlyExplicitRefusalAllowsDiscard(t *testing.T) {
	q := request{Version: 2, ID: 1, Deadline: time.Now().Add(time.Minute).UnixNano(), Table: "t", Operation: "op", UUID: "00000000-0000-0000-0000-000000000001", Snapshot: 8, Kind: "manifests"}
	for _, p := range []commitPermit{{ID: 1}, {ID: 1, Discard: true}, {ID: 1, Allow: true, Discard: true}, {ID: 2, Discard: true}, {ID: 1, Allow: true}} {
		var in, out bytes.Buffer
		_ = json.NewEncoder(&in).Encode(q)
		_ = json.NewEncoder(&in).Encode(p)
		called := false
		err := serve(&in, &out, lakemaintenance.Config{}, func(ctx context.Context, c lakemaintenance.Config) (lakemaintenance.Result, error) {
			called = true
			e := c.BeforeCommit(ctx, "{}")
			if (e == lakemaintenance.ErrPermitRefused) != (p.Discard && !p.Allow && p.ID == 1) {
				t.Fatal(p, e)
			}
			return lakemaintenance.Result{}, e
		}, true)
		if !called || err != nil {
			t.Fatal(err)
		}
	}
}
