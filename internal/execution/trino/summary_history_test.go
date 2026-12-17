package trino

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSummaryHistoryRecovery(t *testing.T) {
	ctx, db, _, seed, _, _, _ := journalFixture(t)
	in := appendAssemblyFixture()
	in.Namespace = seed.Namespace
	binding, _ := SummaryAssemblyBinding(in)
	id := sqlDigest("history/" + binding)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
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
	statements, _ := summaryAssemblyStatements(in)
	var receipts []Result
	for i, s := range statements {
		if _, err = j.begin(ctx, i, s); err != nil {
			t.Fatal(err)
		}
		rows := in.Sources[i].Rows
		commit := in.Previous[i].Commit
		commit.SnapshotID++
		r := Result{ID: "append", CatalogCommit: &commit, UpdateCount: &rows}
		if err = j.complete(ctx, i, r); err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, r)
	}
	outputs, err := SummaryAssemblyOutputs(in, j, receipts)
	if err != nil {
		t.Fatal(err)
	}
	counts := [2]int{SummaryAssemblyHistoryLimit, SummaryAssemblyHistoryLimit}
	catalog := func(_ context.Context, table TableName, marker string) (SummaryCatalogState, error) {
		for i, o := range outputs {
			if o.Table == table && o.Marker == marker {
				return SummaryCatalogState{Commit: o.Commit, Rows: o.Rows, Snapshots: counts[i]}, nil
			}
		}
		return SummaryCatalogState{}, ErrSummaryFence
	}
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Header.Get("X-Trino-Session") != "retry_policy=NONE,lake.expire_snapshots_min_retention=0s" {
			t.Error("missing private session override")
		}
		body, _ := io.ReadAll(r.Body)
		index := -1
		for i, o := range outputs {
			s, _ := summaryHistoryStatement(o.Table)
			if string(body) == s {
				index = i
			}
		}
		if index < 0 {
			t.Error("unexpected mutation", string(body))
			http.Error(w, "bad query", 400)
			return
		}
		counts[index] = 2
		if requests == 1 {
			http.Error(w, "lost committed reply", 503)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "trim_fields", "stats": map[string]string{"state": "FINISHED"}})
	}))
	defer server.Close()
	c, _ := New(server.URL)
	counts = [2]int{SummaryAssemblyHistoryLimit - 1, SummaryAssemblyHistoryLimit - 1}
	if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, catalog); err != nil || requests != 0 {
		t.Fatal("small history performed maintenance", requests, err)
	}
	counts = [2]int{SummaryAssemblyHistoryLimit, SummaryAssemblyHistoryLimit}
	if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, catalog); err == nil {
		t.Fatal("reply loss not injected")
	}
	if err = j.WithAssemblyCompleted(ctx, func(*sql.Tx, []Result) error { t.Fatal("partial maintenance checkpointed"); return nil }); !errors.Is(err, ErrSummaryFence) {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	j, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	counts[0] = SummaryAssemblyHistoryLimit
	if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, catalog); !errors.Is(err, ErrSummaryUnknown) || requests != 1 {
		t.Fatal("uncommitted/unknown trim resubmitted", requests, err)
	}
	counts[0] = 2
	fault := "history_fault_" + in.Namespace
	if _, err = db.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'history receipt commit fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_operations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+in.Namespace+"' AND NEW.ordinal=3 AND NEW.result IS NOT NULL) EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	drop := func(ctx context.Context) error {
		_, e := db.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_operations; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = drop(c)
	})
	if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, catalog); err == nil || !strings.Contains(err.Error(), "history receipt commit fault") || requests != 2 {
		t.Fatal("receipt fault not exercised", requests, err)
	}
	if err = j.WithAssemblyCompleted(ctx, func(*sql.Tx, []Result) error { t.Fatal("failed receipt commit checkpointed"); return nil }); !errors.Is(err, ErrSummaryFence) {
		t.Fatal(err)
	}
	if err = drop(ctx); err != nil {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	j, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, catalog); err != nil || requests != 2 {
		t.Fatal("receipt replay duplicated native mutation", requests, err)
	}
	if c.summaryHistoryCatalog != "" {
		t.Fatal("private retention escaped to shared client")
	}
	if err = j.WithAssemblyCompleted(ctx, func(_ *sql.Tx, r []Result) error {
		if len(r) != 2 {
			t.Fatal("maintenance leaked into serving receipts")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, catalog); err != nil || requests != 2 {
		t.Fatal("completed replay submitted native mutation", requests, err)
	}
	// A changed head/UUID/row count cannot be mistaken for successful expiration.
	for _, field := range []string{"head", "uuid", "rows"} {
		wrong := func(ctx context.Context, table TableName, marker string) (SummaryCatalogState, error) {
			p, e := catalog(ctx, table, marker)
			switch field {
			case "head":
				p.Commit.SnapshotID++
			case "uuid":
				p.Commit.TableUUID = strings.Repeat("f", 36)
			case "rows":
				p.Rows++
			}
			return p, e
		}
		if err = MaintainSummaryAssemblyHistory(ctx, c, j, in, receipts, wrong); !errors.Is(err, ErrSummaryFence) || requests != 2 {
			t.Fatal("changed output authorized maintenance", field, err)
		}
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); err != nil {
		t.Fatal("maintenance receipts could not quiesce", err)
	}
	if _, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("quiescent maintenance job reclaimed", err)
	}
}

func TestSummaryHistoryCompiler(t *testing.T) {
	s, err := summaryHistoryStatement(TableName{"lake", "private", "values"})
	if err != nil || s != `ALTER TABLE "lake"."private"."values" EXECUTE expire_snapshots(retention_threshold => '0s', retain_last => 2)` {
		t.Fatal(s, err)
	}
	if _, err = summaryHistoryStatement(TableName{"lake", "private", "bad;drop"}); err == nil {
		t.Fatal("invalid name accepted")
	}
	in := assemblyFixture()
	legacyBinding, _ := SummaryAssemblyBinding(in)
	// The omitted version must preserve already persisted pre-maintenance jobs,
	// not silently reinterpret their statements or deterministic owner markers.
	oldInput := struct {
		Namespace, Plan string
		After, Through  int64
		Sources         [2]SummaryAssemblyCut
		Targets         [2]TableName
		Previous        *[2]SummaryAssemblyCut
	}{in.Namespace, in.Plan, in.After, in.Through, in.Sources, in.Targets, in.Previous}
	oldStatements, _ := summaryAssemblyStatements(in)
	wire, _ := json.Marshal([]any{"trino-summary-assembly-v1", oldInput, oldStatements})
	if legacyBinding != sqlDigest(string(wire)) {
		t.Fatal("old assembly binding changed")
	}
	in.MetadataRetentionVersion = 1
	currentBinding, _ := SummaryAssemblyBinding(in)
	statements, err := summaryAssemblyStatements(in)
	if err != nil || legacyBinding == currentBinding || !strings.Contains(statements[0], "delete_after_commit_enabled=true,max_previous_versions=4") {
		t.Fatal("native metadata retention missing or not bound", statements, err)
	}
	in.MetadataRetentionVersion = 2
	if _, err = SummaryAssemblyBinding(in); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("unknown retention contract accepted", err)
	}
}
