package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

// Generated input is only a fixture. The real raw-unit backfill and physical
// writers produce the artifacts; no handwritten typed values or proof shortcuts.
// Each copy has its own record/join keys, preventing cross-copy join explosion.
func byteVolumeRawSource(collection string, start, end int64) string {
	_, records, _ := querytest.PlanFixture()
	var ids []string
	for id := range records[collection] {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var tuples []string
	for _, id := range ids {
		tuples = append(tuples, "("+bulkSQLLiteral(id)+","+bulkSQLLiteral(records[collection][id])+")")
	}
	raw := "template"
	for _, key := range []string{"u1", "u2", "u3", "r1", "r2", "g1", "g2"} {
		raw = "replace(" + raw + "," + bulkSQLLiteral(`"`+key+`"`) + "," + bulkSQLLiteral(`"`+key+`/`) + "||suffix||'\"')"
	}
	return fmt.Sprintf(`(WITH copies AS (SELECT md5(i::VARCHAR) suffix FROM range(%d,%d) r(i)),
docs AS (SELECT id||'/'||suffix record_id,%s raw FROM (VALUES %s) v(id,template) CROSS JOIN copies)
SELECT 'tenant' tenant_id,%s collection_id,record_id,1::BIGINT revision,
record_id operation_id,false deleted,encode(raw) raw_bytes,sha256(encode(raw)) content_hash,
encode(json_object('version',%s,'source',json_object('tenant_id','tenant','collection_id',%s,'slice',record_id,'snapshot','1'),'coverage_complete',true)::VARCHAR) profile_json,
false projection_complete FROM docs)`, start, end, raw, strings.Join(tuples, ","), bulkSQLLiteral(collection), bulkSQLLiteral(jsonprofile.Version), bulkSQLLiteral(collection))
}

func writeByteVolumeUnit(ctx context.Context, db *sql.DB, collection string, start, end int64, path string, layout []scalarProjection) (rows int64, resultErr error) {
	source, args, clean, err := projectionBackfillSource(ctx, db, byteVolumeRawSource(collection, start, end), nil, layout)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, clean()) }()
	write := writeScalarArtifact
	if queryspec.ArtifactVersionFor(layout) == queryspec.TypedArtifactVersion {
		write = writeTypedArtifact
	}
	return write(ctx, db, source, args, path, layout)
}

// Finite diagnostic after the frozen screen's first 12,288-row writer failure.
// Same unit and 512-MiB setting, fresh connections, only destination differs.
func TestPreparedByteVolumeWriterDiagnostic(t *testing.T) {
	if os.Getenv("QUERY_BYTE_WRITER_DIAGNOSTIC") != "1" {
		t.Skip("explicit two-arm writer diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cat, _, _ := querytest.PlanFixture()
	layout := preparedDecisionLayouts(cat)["assets"]
	for _, destination := range []string{"local", "s3"} {
		t.Run(destination, func(t *testing.T) {
			db, err := preparedDecisionOpen(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			settings, err := db.QueryContext(ctx, "SELECT name,value FROM duckdb_settings() WHERE name LIKE 's3_uploader_%' OR name IN ('threads','memory_limit','max_temp_directory_size') ORDER BY name")
			if err != nil {
				t.Fatal(err)
			}
			for settings.Next() {
				var name, value string
				if err = settings.Scan(&name, &value); err != nil {
					t.Fatal(err)
				}
				t.Log("writer_setting", name, value)
			}
			settings.Close()
			path := filepath.Join(t.TempDir(), "unit.parquet")
			if destination == "s3" {
				path = fmt.Sprintf("s3://trino-application/byte_writer_%d/unit.parquet", time.Now().UnixNano())
			}
			started := time.Now()
			source, args, clean, err := projectionBackfillSource(ctx, db, byteVolumeRawSource("assets", 0, 2048), nil, layout)
			if err != nil {
				t.Fatal("raw stage", err)
			}
			defer clean()
			var memory uint64
			if err = db.QueryRowContext(ctx, "SELECT sum(memory_usage_bytes) FROM duckdb_memory()").Scan(&memory); err != nil {
				t.Fatal(err)
			}
			t.Logf("writer_stage seconds=%.6f memory_bytes=%d", time.Since(started).Seconds(), memory)
			rows, err := writeTypedArtifact(ctx, db, source, args, path, layout)
			t.Logf("writer_result destination=%s rows=%d seconds=%.6f path=%s error=%v", destination, rows, time.Since(started).Seconds(), path, err)
			if err != nil || rows != 12288 {
				t.Error("writer failed", err)
			}
		})
	}
}

func byteVolumeSnapshot(collection string, copies int64, layout []scalarProjection) TableSnapshot {
	s := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: copies,
		MetadataLocation: "s3://trino-application/byte-volume-fixture/" + collection + "/metadata/source.metadata.json", projections: layout}
	a, err := projectionArtifactPlan(s)
	if err != nil {
		panic(err)
	}
	_, records, _ := querytest.PlanFixture()
	a.RowCount = int64(len(records[collection])) * copies
	s.projectionArtifact = &a
	return s
}

func TestPreparedByteVolumeFixture(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	cat, _, cases := querytest.PlanFixture()
	cut := QueryCut{tenant: cat.Tenant, tables: map[string]TableSnapshot{}}
	for name, layout := range preparedDecisionLayouts(cat) {
		path := filepath.Join(t.TempDir(), name+".parquet")
		rows, err := writeByteVolumeUnit(ctx, db, name, 0, 4, path, layout)
		s := byteVolumeSnapshot(name, 4, layout)
		if err != nil || rows != s.projectionArtifact.RowCount {
			t.Fatal("production fixture writer", name, rows, err)
		}
		var unique int64
		if err = db.QueryRow("SELECT count(DISTINCT record_id) FROM read_parquet(?)", path).Scan(&unique); err != nil || unique != rows {
			t.Fatal("copy identities collided", unique, rows, err)
		}
		s.artifactFilesVariable = "volume_" + name
		if _, err = db.Exec("SET VARIABLE " + s.artifactFilesVariable + " = [" + bulkSQLLiteral(path) + "]"); err != nil {
			t.Fatal(err)
		}
		// Manifest selection is exercised by the live gate. This local preflight
		// points the same compiled file-list variable at local writer outputs.
		s.projectionArtifact.FileCount = 1
		s.projectionArtifact.FilesHash = hashString("fixture")
		cut.tables[name] = s
	}
	cut = fileCountPreparedCut(cut)
	for _, index := range []int{1, 3} {
		plan := cases[index].Plan
		q, err := compileLakeQuery(cut, cat, plan, QueryLimits{100, 1 << 20})
		if err != nil || !q.artifactProjected || strings.Contains(q.text, "iceberg_scan") {
			t.Fatal("fixture raw fallback", err)
		}
		out, err := executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{100, 1 << 20})
		if err != nil || !out.Complete {
			t.Fatal(out, err)
		}
		if err = decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, 4, index == 3); err != nil {
			t.Fatal(err)
		}
	}
	// The protected candidate uses schema IDs rather than fixture aliases.
	// Check the full generated-data oracle, including the selective three-parent
	// result, without changing paths, projection layout or array correlation.
	for _, kind := range []string{"sum", "groups", "field_selective"} {
		catalog, plan, err := completeQueryCatalogPlan(kind)
		if err != nil {
			t.Fatal(err)
		}
		q, err := compileLakeQuery(cut, catalog, plan, QueryLimits{100, 1 << 20})
		if err != nil || !q.artifactProjected {
			t.Fatal("stable field compilation", kind, err)
		}
		out, err := executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{100, 1 << 20})
		copies := int64(4)
		if kind == "field_selective" {
			copies = 1
		}
		if err != nil || !out.Complete {
			t.Fatal(kind, out, err)
		}
		if err := decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, copies, kind == "groups"); err != nil {
			t.Fatal(kind, err)
		}
	}
}

func TestPreparedByteVolumeWriterMemory(t *testing.T) {
	db := stageTestDB(t)
	if _, err := db.Exec("SET memory_limit='512MiB'; SET threads=3; SET preserve_insertion_order=false"); err != nil {
		t.Fatal(err)
	}
	cat, _, _ := querytest.PlanFixture()
	for _, copies := range []int64{2048, 8192} {
		for _, name := range []string{"assets", "people", "teams"} {
			path := filepath.Join(t.TempDir(), "unit.parquet")
			rows, err := writeByteVolumeUnit(context.Background(), db, name, 0, copies, path, preparedDecisionLayouts(cat)[name])
			if err != nil || rows != byteVolumeSnapshot(name, copies, preparedDecisionLayouts(cat)[name]).projectionArtifact.RowCount {
				t.Fatal(name, rows, err)
			}
		}
	}
}

// Fixed-file-count, selected-byte growth. No catalog publication or live model
// accuracy claim: source identities are fixture descriptors and raw fallback is
// forbidden. Actual bucket Parquet, native registration, compilers and guards run.
func TestPreparedByteVolume(t *testing.T) {
	if os.Getenv("QUERY_BYTE_VOLUME_TEST") != "1" {
		t.Skip("explicit finite fixed-memory selected-byte screen")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	schema := fmt.Sprintf("byte_volume_%d", time.Now().UnixNano())
	t.Log("byte_volume_namespace", schema)
	client, err := trino.New("http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	query := func(sql string) trino.Result {
		t.Helper()
		r, err := client.Query(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	query("CREATE SCHEMA lake." + schema)
	register := projectionInteropRegistrarInWarehouse(t, ctx, schema, "trino_application")
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cat, _, cases := querytest.PlanFixture()
	layouts := preparedDecisionLayouts(cat)
	const files = 16
	for rung, copies := range []int64{8192, 32768, 131072} {
		cut := QueryCut{tenant: cat.Tenant, tables: map[string]TableSnapshot{}}
		in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{}}
		var proof strings.Builder
		var fileBytes, compressed, uncompressed, totalRows int64
		var buildTime, registerTime time.Duration
		for _, name := range []string{"assets", "people", "teams"} {
			at := time.Now()
			s := byteVolumeSnapshot(name, copies, layouts[name])
			a := s.projectionArtifact
			prefix := fmt.Sprintf("s3://trino-application/%s/r%d/%s", schema, copies, name)
			a.Location, a.FileCount = prefix+"/manifest.parquet", files
			a.FilesHash = queryspec.ArtifactFilesSeed(*a)
			if _, err = db.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE volume_manifest(ordinal BIGINT,unit_id VARCHAR,unit_version VARCHAR,location VARCHAR,row_count BIGINT,prefix VARCHAR)"); err != nil {
				t.Fatal(err)
			}
			var paths []string
			var counts []int64
			for i := int64(0); i < files; i++ {
				path := fmt.Sprintf("%s/data/%02d.parquet", prefix, i)
				rows, err := writeByteVolumeUnit(ctx, db, name, i*copies/files, (i+1)*copies/files, path, layouts[name])
				if err != nil || rows != a.RowCount/files {
					t.Fatal("unit writer", name, i, rows, err)
				}
				var size, c, u int64
				if err = db.QueryRowContext(ctx, "SELECT file_size_bytes FROM parquet_file_metadata(?)", path).Scan(&size); err != nil {
					t.Fatal(err)
				}
				if err = db.QueryRowContext(ctx, "SELECT sum(total_compressed_size),sum(total_uncompressed_size) FROM parquet_metadata(?)", path).Scan(&c, &u); err != nil {
					t.Fatal(err)
				}
				fileBytes, compressed, uncompressed, totalRows = fileBytes+size, compressed+c, uncompressed+u, totalRows+rows
				f := queryspec.ArtifactFile{UnitID: hashString(fmt.Sprint(i)), UnitVersion: hashString(path), Location: path, RowCount: rows}
				a.FilesHash = queryspec.ArtifactFilesPrefix(a.FilesHash, f)
				if _, err = db.ExecContext(ctx, "INSERT INTO volume_manifest VALUES(?,?,?,?,?,?)", i+1, f.UnitID, f.UnitVersion, path, rows, a.FilesHash); err != nil {
					t.Fatal(err)
				}
				paths, counts = append(paths, path), append(counts, rows)
			}
			if _, err = db.ExecContext(ctx, "COPY volume_manifest TO "+bulkSQLLiteral(a.Location)+" (FORMAT PARQUET,COMPRESSION ZSTD)"); err != nil {
				t.Fatal(err)
			}
			buildTime += time.Since(at)
			at = time.Now()
			table := fmt.Sprintf("r%d_%s", copies, name)
			ddl, err := trino.ProjectionArtifactColumns(a.Version, layouts[name])
			if err != nil {
				t.Fatal(err)
			}
			query("CREATE TABLE lake." + schema + "." + table + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
			register(table, paths, counts)
			history := query("SELECT snapshot_id FROM lake." + schema + ".\"" + table + "$history\" ORDER BY made_current_at DESC LIMIT 1")
			id, err := strconv.ParseInt(string(history.Rows[0][0]), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			registerTime += time.Since(at)
			cut.tables[name] = s
			in.Sources[name] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "raw_not_registered_" + name}, SnapshotID: s.SnapshotID, TableUUID: s.TableUUID,
				Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: table}, SnapshotID: id, Artifact: *a, Layout: layouts[name]}}
			proof.WriteString(name + ":" + a.FilesHash + "\n")
		}
		if totalRows != copies*11 {
			t.Fatal("wrong fixture population", totalRows)
		}
		t.Logf("byte_volume_build %s", mustJSON(map[string]any{"copies": copies, "rows": totalRows, "files": 3 * files, "file_bytes": fileBytes, "compressed_column_bytes": compressed, "uncompressed_column_bytes": uncompressed, "build_seconds": buildTime.Seconds(), "registration_seconds": registerTime.Seconds(), "proof": hashString(proof.String())}))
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
						runPreparedCostQuery(t, ctx, "byte_volume", engine, kind, files*3, repetition, copies, hashString(proof.String()), cut, in, plan, client)
					}) {
						t.Fatal("frozen selected-byte screen stopped at first failed arm; fixture retained", schema)
					}
				}
			}
		}
	}
}
