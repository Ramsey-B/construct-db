package trino

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

type unresolvedAssemblyWrite struct{ calls int }

func (c *unresolvedAssemblyWrite) QueryObserved(_ context.Context, _ string, observe func(string) error) (Result, error) {
	c.calls++
	if err := observe("lost_insert"); err != nil {
		return Result{}, err
	}
	return Result{}, ErrSummaryUnknown
}

func TestSummaryAssemblyUnresolvedAppendNeverResubmits(t *testing.T) {
	ctx, db, _, countInput, _, _, _ := journalFixture(t)
	in := appendAssemblyFixture()
	in.Namespace = countInput.Namespace
	binding, err := SummaryAssemblyBinding(in)
	if err != nil {
		t.Fatal(err)
	}
	id := sqlDigest("assembly-unknown/" + binding)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = EnrollSummaryJob(ctx, tx, in.Namespace, id, binding); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	catalog := func(_ context.Context, table TableName, marker string) (SummaryCatalogState, error) {
		for i, s := range in.Sources {
			if table == s.Table && marker == s.Marker {
				return SummaryCatalogState{Commit: s.Commit, Rows: s.Rows, Snapshots: 1}, nil
			}
			p := in.Previous[i]
			if table == p.Table && marker == p.Marker {
				return SummaryCatalogState{Commit: p.Commit, Rows: p.Rows, Snapshots: 1}, nil
			}
		}
		return SummaryCatalogState{}, ErrSummaryFence
	}
	client := &unresolvedAssemblyWrite{}
	if _, err = StageSummaryAssembly(ctx, client, j, in, catalog); !errors.Is(err, ErrSummaryUnknown) {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	j, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = StageSummaryAssembly(ctx, client, j, in, catalog); err == nil || client.calls != 1 {
		t.Fatal("unresolved append repeated", client.calls, err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
}

func assemblyFixture() SummaryAssemblyInput {
	in := SummaryAssemblyInput{Namespace: "generic", Plan: strings.Repeat("a", 64), Through: 128}
	for i, kind := range []string{"values", "fields"} {
		in.Sources[i] = SummaryAssemblyCut{Table: TableName{"lake", "fixture", "batch_" + kind}, Commit: SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 9007199254740993}, Rows: 2, Marker: "batch-owner"}
		in.Targets[i] = TableName{"lake", "fixture", "assembled_" + kind}
	}
	return in
}

func appendAssemblyFixture() SummaryAssemblyInput {
	in := assemblyFixture()
	in.After, in.Through = 128, 256
	previous := [2]SummaryAssemblyCut{}
	for i := range previous {
		previous[i] = SummaryAssemblyCut{Table: in.Targets[i], Commit: SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000002", SnapshotID: 9007199254740994}, Rows: 4, Marker: "assembly-owner"}
	}
	in.Previous = &previous
	return in
}

func TestSummaryAssemblyCompiler(t *testing.T) {
	in := assemblyFixture()
	first, err := summaryAssemblyStatements(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range first {
		if !strings.HasPrefix(s, "CREATE TABLE ") || !strings.Contains(s, "FOR VERSION AS OF 9007199254740993") {
			t.Fatal(s)
		}
	}
	in = appendAssemblyFixture()
	next, err := summaryAssemblyStatements(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range next {
		if !strings.HasPrefix(s, "INSERT INTO ") || strings.Contains(s, "UNION") || strings.Contains(s, "GROUP BY") || strings.Count(s, " FROM ") != 1 {
			t.Fatal(s)
		}
	}
	binding, _ := SummaryAssemblyBinding(in)
	in.Through = 1000000000
	large, err := summaryAssemblyStatements(in)
	other, _ := SummaryAssemblyBinding(in)
	if err != nil || !reflect.DeepEqual(next, large) || binding == other {
		t.Fatal("size depends on cut count or range unbound", err)
	}
	for _, mutate := range []func(*SummaryAssemblyInput){
		func(i *SummaryAssemblyInput) { i.Targets[1] = i.Targets[0] },
		func(i *SummaryAssemblyInput) { i.Targets[0] = i.Sources[1].Table },
		func(i *SummaryAssemblyInput) { i.Sources[1] = i.Sources[0] },
		func(i *SummaryAssemblyInput) { i.Sources[0].Commit.SnapshotID = 0 },
		func(i *SummaryAssemblyInput) { i.Sources[0].Commit.TableUUID = "invalid" },
		func(i *SummaryAssemblyInput) { i.Sources[0].Table.Table = ";drop" },
		func(i *SummaryAssemblyInput) { i.Sources[0].Rows = -1 },
		func(i *SummaryAssemblyInput) { i.Previous[0].Rows = math.MaxInt64 },
		func(i *SummaryAssemblyInput) { i.Previous[0].Table = i.Sources[0].Table },
		func(i *SummaryAssemblyInput) { i.Previous[0].Marker = "" },
		func(i *SummaryAssemblyInput) { i.Previous = nil },
		func(i *SummaryAssemblyInput) { i.Plan = "" },
		func(i *SummaryAssemblyInput) { i.Through = i.After },
	} {
		bad := appendAssemblyFixture()
		mutate(&bad)
		if _, e := SummaryAssemblyBinding(bad); e == nil {
			t.Fatal("bad assembly accepted", bad)
		}
	}
}

func TestSummaryAssemblyCommitProof(t *testing.T) {
	in := appendAssemblyFixture()
	for _, name := range []string{"valid", "query", "parent", "uuid", "same_snapshot", "rows", "added", "missing_added", "deleted", "removed", "delete_files", "operation", "unknown_query"} {
		t.Run(name, func(t *testing.T) {
			p := SummaryCatalogState{Commit: SummaryTableCommit{TableUUID: in.Previous[0].Commit.TableUUID, SnapshotID: 9007199254740995}, Parent: in.Previous[0].Commit.SnapshotID, Rows: 6, Snapshots: 2, Summary: map[string]string{"trino_query_id": "q1", "operation": "append", "added-records": "2"}}
			query := "q1"
			switch name {
			case "query":
				p.Summary["trino_query_id"] = "foreign"
			case "parent":
				p.Parent--
			case "uuid":
				p.Commit.TableUUID = "00000000-0000-0000-0000-000000000003"
			case "same_snapshot":
				p.Commit.SnapshotID = p.Parent
			case "rows":
				p.Rows++
			case "added":
				p.Summary["added-records"] = "3"
			case "missing_added":
				delete(p.Summary, "added-records")
			case "deleted":
				p.Summary["deleted-records"] = "1"
			case "removed":
				p.Summary["removed-data-files"] = "1"
			case "delete_files":
				p.Summary["total-delete-files"] = "1"
			case "operation":
				p.Summary["operation"] = "overwrite"
			case "unknown_query":
				query = ""
			}
			err := verifyAssemblyCommit(in, 0, query, p)
			if (err == nil) != (name == "valid") {
				t.Fatal(name, err)
			}
		})
	}
}

func TestSummaryAssemblyZeroRowContracts(t *testing.T) {
	for _, in := range []SummaryAssemblyInput{assemblyFixture(), appendAssemblyFixture()} {
		for i := range in.Sources {
			in.Sources[i].Rows = 0
			if in.Previous != nil {
				in.Previous[i].Rows = 0
			}
		}
		if _, err := SummaryAssemblyBinding(in); err != nil {
			t.Fatal(err)
		}
		zero := int64(0)
		commit := SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000002", SnapshotID: 9007199254740994}
		if !validAssemblyResult(in, 0, Result{UpdateCount: &zero, CatalogCommit: &commit}) {
			t.Fatal("valid empty result rejected")
		}
		if in.Previous != nil {
			commit.SnapshotID++
			if validAssemblyResult(in, 0, Result{UpdateCount: &zero, CatalogCommit: &commit}) {
				t.Fatal("no-op adopted new snapshot")
			}
			commit = in.Previous[0].Commit
			if validAssemblyResult(in, 0, Result{ID: "unexpected_write", UpdateCount: &zero, CatalogCommit: &commit}) {
				t.Fatal("no-op adopted write receipt")
			}
		} else if err := verifyAssemblyCommit(in, 0, "", SummaryCatalogState{Commit: commit, Rows: 0, Snapshots: 1}); err != nil {
			t.Fatal("empty CTAS cannot recover", err)
		}
	}
}

func TestSummaryAssemblyEmptySuffixJournal(t *testing.T) {
	ctx, db, _, countInput, _, _, _ := journalFixture(t)
	in := appendAssemblyFixture()
	in.Namespace = countInput.Namespace
	for i := range in.Sources {
		in.Sources[i].Rows = 0
	}
	binding, err := SummaryAssemblyBinding(in)
	if err != nil {
		t.Fatal(err)
	}
	id := sqlDigest("assembly-empty/" + binding)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = EnrollSummaryJob(ctx, tx, in.Namespace, id, binding); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	mode := "source_rows"
	catalog := func(_ context.Context, table TableName, marker string) (SummaryCatalogState, error) {
		for i, s := range in.Sources {
			if table == s.Table && marker == s.Marker {
				state := SummaryCatalogState{Commit: s.Commit, Rows: 0, Snapshots: 1}
				if mode == "source_rows" {
					state.Rows = 1
				}
				if mode == "source_cut" {
					state.Commit.SnapshotID++
				}
				return state, nil
			}
			p := in.Previous[i]
			if table == p.Table && marker == p.Marker {
				state := SummaryCatalogState{Commit: p.Commit, Rows: p.Rows, Snapshots: 1}
				if mode == "target_cut" {
					state.Commit.SnapshotID++
				}
				if mode == "target_rows" {
					state.Rows++
				}
				return state, nil
			}
		}
		return SummaryCatalogState{}, ErrSummaryUnknown
	}
	client := &unresolvedAssemblyWrite{}
	for _, invalid := range []string{"source_rows", "source_cut", "target_cut", "target_rows"} {
		mode = invalid
		if _, err = StageSummaryAssembly(ctx, client, j, in, catalog); !errors.Is(err, ErrSummaryFence) || client.calls != 0 {
			t.Fatal(mode, client.calls, err)
		}
	}
	// Fail receipt COMMIT after verifying a no-op: the intent survives but no
	// completed operation may leak, and retry must still submit no engine work.
	fault := "empty_reject_" + in.Namespace
	if _, err = db.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected empty receipt commit failure'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_operations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+in.Namespace+"' AND NEW.result IS NOT NULL) EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	dropFault := func(ctx context.Context) error {
		_, e := db.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_operations; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = dropFault(cleanup)
	})
	mode = "valid"
	if _, err = StageSummaryAssembly(ctx, client, j, in, catalog); err == nil || !strings.Contains(err.Error(), "injected empty receipt commit failure") {
		t.Fatal("no-op COMMIT fault missing", err)
	}
	var completed int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND result IS NOT NULL`, in.Namespace, id).Scan(&completed); err != nil || completed != 0 || client.calls != 0 {
		t.Fatal("failed no-op receipt leaked", completed, client.calls, err)
	}
	if err = dropFault(ctx); err != nil {
		t.Fatal(err)
	}
	// Restart after the pre-operation intent, without a completion receipt.
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	stale := j
	j, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	mode = "valid"
	if _, err = StageSummaryAssembly(ctx, client, stale, in, catalog); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("stale no-op worker accepted", err)
	}
	receipts, err := StageSummaryAssembly(ctx, client, j, in, catalog)
	if err != nil || len(receipts) != 2 || client.calls != 0 {
		t.Fatal(receipts, client.calls, err)
	}
	outputs, err := SummaryAssemblyOutputs(in, j, receipts)
	if err != nil || outputs != *in.Previous {
		t.Fatal("no-op changed outputs", outputs, err)
	}
	// Completed replay must not read/adopt the potentially advanced head.
	noCatalog := func(context.Context, TableName, string) (SummaryCatalogState, error) {
		t.Fatal("completed no-op reread catalog")
		return SummaryCatalogState{}, ErrSummaryUnknown
	}
	if _, err = StageSummaryAssembly(ctx, client, j, in, noCatalog); err != nil || client.calls != 0 {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
}
