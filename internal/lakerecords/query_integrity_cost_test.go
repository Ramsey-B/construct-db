package lakerecords

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec/querytest"
)

// Read-only replay of retained volume files. No regeneration, registration,
// altered guards, cache flush, resource change or retry after a failed arm.
func TestPreparedIntegrityRetained(t *testing.T) {
	schema := os.Getenv("QUERY_INTEGRITY_RETAINED_SCHEMA")
	if schema == "" {
		t.Skip("explicit retained volume fixture")
	}
	if !regexp.MustCompile(`^byte_volume_[0-9]+$`).MatchString(schema) {
		t.Fatal("invalid retained fixture namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	client, err := trino.New("http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	cat, _, cases := querytest.PlanFixture()
	layouts := preparedDecisionLayouts(cat)
	for rung, copies := range []int64{32768, 131072} {
		cut := QueryCut{tenant: cat.Tenant, tables: map[string]TableSnapshot{}}
		in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{}}
		var proof strings.Builder
		for _, name := range []string{"assets", "people", "teams"} {
			s := byteVolumeSnapshot(name, copies, layouts[name])
			a := s.projectionArtifact
			a.Location = fmt.Sprintf("s3://trino-application/%s/r%d/%s/manifest.parquet", schema, copies, name)
			a.FileCount = 16
			if err = db.QueryRowContext(ctx, "SELECT prefix FROM read_parquet(?) WHERE ordinal=16", a.Location).Scan(&a.FilesHash); err != nil {
				t.Fatal(err)
			}
			// prepareArtifactFiles rechecks ordered membership and full population
			// on every DuckDB arm; Trino must register exactly these same paths.
			table := fmt.Sprintf("r%d_%s", copies, name)
			history, e := client.Query(ctx, "SELECT snapshot_id FROM lake."+schema+".\""+table+"$history\" ORDER BY made_current_at DESC LIMIT 1")
			if e != nil || len(history.Rows) != 1 {
				t.Fatal(history, e)
			}
			id, e := strconv.ParseInt(string(history.Rows[0][0]), 10, 64)
			if e != nil {
				t.Fatal(e)
			}
			inventory, e := client.Query(ctx, "SELECT file_path,record_count FROM lake."+schema+".\""+table+"$files\" ORDER BY file_path")
			if e != nil || len(inventory.Rows) != 16 {
				t.Fatal(inventory, e)
			}
			for i, row := range inventory.Rows {
				path := fmt.Sprintf("s3://trino-application/%s/r%d/%s/data/%02d.parquet", schema, copies, name, i)
				if string(row[0]) != strconv.Quote(path) || string(row[1]) != strconv.FormatInt(a.RowCount/16, 10) {
					t.Fatal("registered files differ", row)
				}
			}
			cut.tables[name] = s
			in.Sources[name] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "raw_not_registered_" + name}, SnapshotID: s.SnapshotID, TableUUID: s.TableUUID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: table}, SnapshotID: id, Artifact: *a, Layout: layouts[name]}}
			proof.WriteString(name + ":" + a.FilesHash + "\n")
		}
		cut = fileCountPreparedCut(cut)
		for repetition := 0; repetition < 3; repetition++ {
			engines := []string{"duckdb", "trino"}
			if (rung+repetition)%2 != 0 {
				engines = []string{"trino", "duckdb"}
			}
			for _, kind := range []string{"sum", "groups"} {
				plan := cases[1].Plan
				if kind == "groups" {
					plan = cases[3].Plan
				}
				for _, engine := range engines {
					if !t.Run(fmt.Sprintf("r%d_%s_%s_%d", copies, engine, kind, repetition), func(t *testing.T) {
						runPreparedCostQuery(t, ctx, "integrity_cost", engine, kind, 48, repetition, copies, hashString(proof.String()), cut, in, plan, client)
					}) {
						t.Fatal("stopped at first failed arm")
					}
				}
			}
		}
	}
}
