package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"sort"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemapg"
)

// Replays a server-created synthetic failure witness on newly protected versions
// of the SAME physical sources. It never resolves a replacement raw/typed head.
func TestRetainedSelectiveWitness(t *testing.T) {
	path := os.Getenv("RETAINED_SELECTIVE_WITNESS")
	if path == "" {
		t.Skip("explicit retained synthetic witness")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	type witness struct {
		Plan          QueryPlan
		Limits        QueryLimits
		Sources       []collectionapi.CollectionVersion
		ExpectedIDs   []string
		CapturedState json.RawMessage
	}
	var report struct{ Observations []struct{ Witness *witness } }
	if err = json.Unmarshal(b, &report); err != nil {
		t.Fatal(err)
	}
	var w *witness
	for _, o := range report.Observations {
		if o.Witness != nil && len(o.Witness.CapturedState) > 0 {
			w = o.Witness
			break
		}
	}
	if w == nil {
		t.Fatal("no physical failure witness")
	}
	var state recordCursorState
	if err = json.Unmarshal(w.CapturedState, &state); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	control, err := sql.Open("pgx", "postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	admission := &Admission{control: control, store: &Store{open: completeQueryReaderOpen}, namespace: "trino_application"}
	load, err := indexCostLoader(ctx, "generic")
	if err != nil {
		t.Fatal(err)
	}
	postingLoad, err := indexCostLoader(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	repo, err := schemapg.New(control, admission.namespace)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"raw", "typed", "indexed"} {
		t.Run(mode, func(t *testing.T) {
			options := QueryReaderOptions{ProtectCuts: true, ReuseEngine: true, Open: completeQueryReaderOpen, UsePublishedFieldContracts: mode != "raw", RawBaseline: mode == "raw"}
			if mode == "indexed" {
				options.PostingLoad = postingLoad
			}
			reader, err := NewQueryReader(admission, load, options)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			saved := state
			saved.Until = time.Now().Add(time.Minute)
			cut := saved.cut(reader)
			if mode == "raw" {
				for name, s := range cut.tables {
					s.projections = nil
					s.projectionArtifact = nil
					cut.tables[name] = s
				}
			}
			if err = reader.registerCut(ctx, &cut, nil); err != nil {
				t.Fatal(err)
			}
			defer reader.ReleaseCut(context.Background(), cut)
			if err = reader.finalizeCut(ctx, cut); err != nil {
				t.Fatal(err)
			}
			api := &CollectionAPI{repo: repo, reader: reader, admission: admission}
			q := collectionapi.Query{Plan: w.Plan, Limits: queryspec.Limits(w.Limits), Collections: w.Sources}
			cat, err := api.snapshotQueryCatalog(ctx, saved, q)
			if err != nil {
				t.Fatal(err)
			}
			observed := WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
				if e.End {
					t.Logf("phase=%s ms=%d", e.Phase, e.Elapsed.Milliseconds())
				}
			})
			var result QueryResult
			err = reader.runCompiledQuery(observed, cut, cat, w.Plan, w.Limits, func(ctx context.Context, db *sql.DB, q querySQL) error {
				bound, e := bindQueryStatement(q.text, q.args)
				if e != nil {
					return e
				}
				t.Logf("sql=%s args=%v", bound.text, bound.args)
				result, e = executeLakeQuery(ctx, db, q, cut, w.Plan, w.Limits)
				return e
			})
			if err != nil {
				t.Fatal(preparedDecisionError(err))
			}
			ids := make([]string, 0, len(result.Records))
			for _, record := range result.Records {
				ids = append(ids, record.ID)
			}
			sort.Strings(ids)
			want := map[string]bool{}
			for _, id := range w.ExpectedIDs {
				want[id] = true
			}
			for _, id := range ids {
				delete(want, id)
			}
			missing := []string{}
			for id := range want {
				missing = append(missing, id)
			}
			sort.Strings(missing)
			t.Logf("mode=%s count=%d complete=%t ids=%v missing=%v", mode, result.Count, result.Complete, ids, missing)
			if !result.Complete || len(ids) != len(w.ExpectedIDs) || len(missing) != 0 {
				t.Error("incorrect retained selection")
			}
		})
	}
}
