package lakerecords

// Explicit OFFLINE qualification of retained files. This is not production
// admission or a legacy backfill: no owner, summary or bucket object is changed.
// The old complete source guards must pass before test-local capabilities exist.
import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func publishedCostPlan(kind string) queryspec.Plan {
	_, _, cases := querytest.PlanFixture()
	p := cases[1].Plan
	if kind == "groups" {
		return cases[3].Plan
	}
	if kind == "field_selective" {
		p.Predicates = append(append([]queryspec.Predicate(nil), p.Predicates...), queryspec.Predicate{Side: "assets", Field: "user", Op: "eq", Value: []byte(`"u1/cfcd208495d565ef66e7dff9f98764da"`)})
	}
	return p
}

// Only fields actually checked by the grouped plan may receive witnesses. Do
// not invent evidence for unselected fields (e.g. teams.constructed ancestors).
func publishedCostWitnesses(name string, layout []scalarProjection, cat QueryCatalog) []queryspec.FieldWitness {
	ids := map[string][]string{"assets": {"enabled", "user", "realm", "cost", "label"}, "people": {"principal", "realm", "team"}, "teams": {"active", "code"}}[name]
	var out []queryspec.FieldWitness
	for _, id := range ids {
		f := cat.Collections[name].Fields[id]
		for _, p := range layout {
			if p.Matches(f) || p.CoversSubtree([]QueryField{f}) {
				out = append(out, queryspec.FieldWitness{Projection: p.Alias, Field: f})
			}
		}
	}
	return out
}

func checkPublishedCostManifest(ctx context.Context, db *sql.DB, location, root string, perFile int64) error {
	rows, err := db.QueryContext(ctx, "SELECT ordinal,location,row_count FROM read_parquet(?) ORDER BY ordinal", location)
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var ordinal, count int64
		var path string
		if err := rows.Scan(&ordinal, &path, &count); err != nil {
			return err
		}
		if ordinal != int64(n+1) || path != fmt.Sprintf("%sdata/%02d.parquet", root, n) || count != perFile {
			return fmt.Errorf("manifest/native inventory differs: %d %s %d", ordinal, path, count)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != 16 {
		return fmt.Errorf("expected sixteen retained files, got %d", n)
	}
	return nil
}

func TestPublishedCostRetainedInventory(t *testing.T) {
	if os.Getenv("QUERY_PUBLISHED_COST_TEST") != "1" {
		t.Skip("explicit read-only retained inventory validation")
	}
	schema := os.Getenv("QUERY_INTEGRITY_RETAINED_SCHEMA")
	if !regexp.MustCompile(`^byte_volume_[0-9]+$`).MatchString(schema) {
		t.Fatal("invalid retained namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, records, _ := querytest.PlanFixture()
	for _, copies := range []int64{8192, 32768, 131072} {
		for _, name := range []string{"assets", "people", "teams"} {
			root := fmt.Sprintf("s3://trino-application/%s/r%d/%s/", schema, copies, name)
			if err := checkPublishedCostManifest(ctx, db, root+"manifest.parquet", root, copies*int64(len(records[name]))/16); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Log("all nine manifests exactly match the 144 native inventory entries checked by the comparison")
}

func TestPublishedCostRetained(t *testing.T) {
	if os.Getenv("QUERY_PUBLISHED_COST_TEST") != "1" {
		t.Skip("explicit offline retained compiler comparison")
	}
	schema := os.Getenv("QUERY_INTEGRITY_RETAINED_SCHEMA")
	if !regexp.MustCompile(`^byte_volume_[0-9]+$`).MatchString(schema) {
		t.Fatal("invalid retained namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	client, err := trino.New("http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cat, records, _ := querytest.PlanFixture()
	layouts := preparedDecisionLayouts(cat)
	for rung, copies := range []int64{8192, 32768, 131072} {
		cut := QueryCut{tenant: cat.Tenant, tables: map[string]TableSnapshot{}}
		in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{}}
		sources := map[string]map[string]string{"duckdb": {}, "trino": {}}
		var proof strings.Builder
		for _, name := range []string{"assets", "people", "teams"} {
			s := byteVolumeSnapshot(name, copies, layouts[name])
			a := s.projectionArtifact
			root := fmt.Sprintf("s3://trino-application/%s/r%d/%s/", schema, copies, name)
			a.Location, a.FileCount = root+"manifest.parquet", 16
			if err := db.QueryRowContext(ctx, "SELECT prefix FROM read_parquet(?) WHERE ordinal=16", a.Location).Scan(&a.FilesHash); err != nil {
				t.Fatal(err)
			}
			if err := checkPublishedCostManifest(ctx, db, a.Location, root, a.RowCount/16); err != nil {
				t.Fatal(err)
			}
			table := fmt.Sprintf("r%d_%s", copies, name)
			history, err := client.Query(ctx, "SELECT snapshot_id FROM lake."+schema+".\""+table+"$history\" ORDER BY made_current_at DESC LIMIT 1")
			if err != nil || len(history.Rows) != 1 {
				t.Fatal(history, err)
			}
			id, err := strconv.ParseInt(string(history.Rows[0][0]), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			inventory, err := client.Query(ctx, "SELECT file_path,record_count FROM lake."+schema+".\""+table+"$files\" ORDER BY file_path")
			if err != nil || len(inventory.Rows) != 16 {
				t.Fatal(inventory, err)
			}
			var paths []string
			for i, row := range inventory.Rows {
				path := fmt.Sprintf("%sdata/%02d.parquet", root, i)
				if string(row[0]) != strconv.Quote(path) || string(row[1]) != strconv.FormatInt(copies*int64(len(records[name]))/16, 10) {
					t.Fatal("different retained files", row)
				}
				paths = append(paths, bulkSQLLiteral(path))
				proof.WriteString(path + ":" + string(row[1]) + "\n")
			}
			sources["duckdb"][name] = "read_parquet([" + strings.Join(paths, ",") + "])"
			sources["trino"][name] = fmt.Sprintf("lake.%s.%s FOR VERSION AS OF %d", schema, table, id)
			cut.tables[name] = s
			in.Sources[name] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "absent_raw_" + name}, TableUUID: s.TableUUID, SnapshotID: s.SnapshotID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: table}, SnapshotID: id, Artifact: *a, Layout: layouts[name]}}
		}
		// Explicitly timed offline audit, not an unreported first-query pass.
		audit, err := trino.CompileQuery(in, publishedCostPlan("groups"), queryspec.Limits{Rows: 100, Bytes: 1 << 20})
		if err != nil || len(audit.Integrity) != 3 || len(audit.Coverage) != 3 {
			t.Fatal("missing offline audit", err)
		}
		at := time.Now()
		for phase, statements := range [][]string{audit.Integrity, audit.Coverage, audit.Contracts, audit.Transforms} {
			for _, statement := range statements {
				auditCtx, done := context.WithTimeout(ctx, 60*time.Second)
				r, err := client.Query(auditCtx, statement)
				done()
				if err != nil || len(r.Rows) != 1 || len(r.Rows[0]) != 1 || string(r.Rows[0][0]) != "0" {
					t.Fatal("offline audit rejected retained source", phase, r, err)
				}
				profile, err := client.Profile(ctx, r.ID)
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("published_cost_audit %s", mustJSON(map[string]any{"copies": copies, "phase": phase, "query_id": r.ID, "stats": profile.Stats}))
			}
		}
		t.Logf("published_cost_audit_total copies=%d seconds=%.6f", copies, time.Since(at).Seconds())
		for name, s := range cut.tables {
			s.fieldContracts, err = queryspec.NewPreparedFieldContracts(*s.projectionArtifact, s.projections, publishedCostWitnesses(name, s.projections, cat))
			if err != nil {
				t.Fatal(err)
			}
			s.publication, err = queryspec.NewPreparedPublication(*s.projectionArtifact, s.projections, cat.Tenant, name)
			if err != nil {
				t.Fatal(err)
			}
			cut.tables[name] = s
			in.Sources[name].Prepared.FieldContracts, in.Sources[name].Prepared.Publication = s.fieldContracts, s.publication
		}
		cut = fileCountPreparedCut(cut)
		for repetition := 0; repetition < 3; repetition++ {
			engines := []string{"duckdb", "trino"}
			if (rung+repetition)%2 != 0 {
				engines = []string{"trino", "duckdb"}
			}
			for _, kind := range []string{"sum", "groups", "field_selective"} {
				for _, engine := range engines {
					modes := []string{"native", "compiled"}
					if (rung+repetition)%2 != 0 {
						modes = []string{"compiled", "native"}
					}
					for _, mode := range modes {
						if !t.Run(fmt.Sprintf("r%d_%s_%s_%s_%d", copies, engine, mode, kind, repetition), func(t *testing.T) {
							if mode == "native" {
								runNativeSQL(t, ctx, client, engine, kind, sources[engine], copies, repetition, hashString(proof.String()))
							} else {
								runPreparedCostQuery(t, ctx, "published_cost", engine, kind, 48, repetition, copies, hashString(proof.String()), cut, in, publishedCostPlan(kind), client)
							}
						}) {
							t.Fatal("stopped at first failed arm")
						}
					}
				}
			}
		}
	}
}
