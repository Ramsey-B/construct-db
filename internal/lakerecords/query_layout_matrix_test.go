package lakerecords

// A finite physical-layout diagnostic, not a publication or whole-query gate.
// Use one real retained typed-array file, including every column and proof. The
// candidates are isolated immutable bucket objects and never acquire read
// authority. Production publication and the complete comparison remain separate.
import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/testutil/querywork"
)

func layoutMatrixIDs(ids []string, count int, spread bool) []string {
	if count < 1 || count > len(ids) {
		return nil
	}
	out := make([]string, count)
	for i := range out {
		at := len(ids)/2 + i
		if spread {
			at = (i + 1) * len(ids) / (count + 1)
		}
		if at >= len(ids) {
			return nil
		}
		out[i] = ids[at]
	}
	return out
}

func layoutMatrixRead(ctx context.Context, db *sql.DB, source string, ids []string) (map[string]string, error) {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = bulkSQLLiteral(id)
	}
	if len(values) == 0 {
		return nil, ErrEvidence
	}
	// Mirror selected-source equality plus bounding range. Hash all columns so
	// nested arrays/proofs cannot be silently omitted by this physical screen.
	rows, err := db.QueryContext(ctx, "SELECT record_id,sha256(to_json(p)) FROM "+source+" p WHERE record_id IN ("+strings.Join(values, ",")+") AND record_id >= "+values[0]+" AND record_id <= "+values[len(values)-1])
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for rows.Next() {
		var id, digest string
		if err = rows.Scan(&id, &digest); err != nil {
			break
		}
		if _, exists := out[id]; exists {
			err = ErrEvidence
			break
		}
		out[id] = digest
	}
	return out, errors.Join(err, rows.Err(), rows.Close())
}

func TestSelectedFileLayoutMatrix(t *testing.T) {
	if os.Getenv("QUERY_LAYOUT_MATRIX") != "1" {
		t.Skip("explicit finite local-bucket layout diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	const ns = "complete_query_1794519188213503962"
	f, err := openPreparedDecisionSource(ctx, ns, "", ns, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	var source string
	if err = f.control.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 ORDER BY ordinal LIMIT 1`, ns, cut.tables["assets"].projectionArtifact.Location).Scan(&source); err != nil {
		t.Fatal(err)
	}
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Materialize once locally. Subsequent diagnostic objects cannot outlive a
	// source pin problem: all their bytes come from this completed exact read.
	if _, err = db.ExecContext(ctx, "CREATE TEMP TABLE layout_source AS SELECT * FROM read_parquet(?) ORDER BY record_id", source); err != nil {
		t.Fatal(err)
	}
	if err = f.reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	var total int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM layout_source").Scan(&total); err != nil || total < 48000 {
		t.Fatal("retained unit size", total, err)
	}
	client := s3.New(s3.Options{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", ""), BaseEndpoint: aws.String("http://objects:9000"), UsePathStyle: true})
	publisher := &projectionPublisher{client: client, bucket: "trino-application"}
	run := fmt.Sprintf("layout-matrix-%d", time.Now().UnixNano())
	t.Logf("layout_matrix_source %s", mustJSON(map[string]any{"run": run, "source": source, "rows": total, "production_default_changed": false}))
	for _, divisor := range []int{16, 4, 1} {
		n := total / divisor
		if _, err = db.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE layout_input AS SELECT * FROM layout_source ORDER BY record_id LIMIT ?", n); err != nil {
			t.Fatal(err)
		}
		rows, err := db.QueryContext(ctx, "SELECT record_id FROM layout_input ORDER BY record_id")
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		if err = errors.Join(rows.Err(), rows.Close()); err != nil || len(ids) != n {
			t.Fatal("ID inventory", err)
		}
		for _, groupSize := range []int{0, 2048, 8192} {
			started := time.Now()
			local := filepath.Join(t.TempDir(), "candidate.parquet")
			options := "FORMAT PARQUET, COMPRESSION ZSTD"
			if groupSize > 0 {
				options += fmt.Sprintf(", ROW_GROUP_SIZE %d", groupSize)
			}
			var written int64
			if err = db.QueryRowContext(ctx, "COPY (SELECT * FROM layout_input ORDER BY record_id) TO "+bulkSQLLiteral(local)+" ("+options+")").Scan(&written); err != nil || written != int64(n) {
				t.Fatal("candidate write", written, err)
			}
			// Exact multiset equivalence across every typed column, before upload.
			var diff int
			if err = db.QueryRowContext(ctx, `SELECT count(*) FROM ((SELECT * FROM layout_input EXCEPT ALL SELECT * FROM read_parquet(?)) UNION ALL (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM layout_input))`, local, local).Scan(&diff); err != nil || diff != 0 {
				t.Fatal("candidate changed data", diff, err)
			}
			var groups int
			var largest int64
			if err = db.QueryRowContext(ctx, `SELECT count(*),max(row_group_num_rows) FROM parquet_metadata(?) WHERE path_in_schema='record_id'`, local).Scan(&groups, &largest); err != nil {
				t.Fatal(err)
			}
			path := fmt.Sprintf("s3://trino-application/diagnostics/%s/%d-%d.parquet", run, n, groupSize)
			if err = publisher.publish(ctx, path, local); err != nil {
				t.Fatal(err)
			}
			stat, err := os.Stat(local)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("layout_matrix_preparation %s", mustJSON(map[string]any{"rows": n, "group_size": groupSize, "groups": groups, "largest_group": largest, "stored_bytes": stat.Size(), "seconds": time.Since(started).Seconds(), "path": path, "exact": true}))
			for _, spread := range []bool{false, true} {
				for _, count := range []int{1, 5, 16, 256} {
					selected := layoutMatrixIDs(ids, count, spread)
					want, err := layoutMatrixRead(ctx, db, "layout_input", selected)
					if err != nil || len(want) != count {
						t.Fatal("oracle", err)
					}
					qctx, stop := context.WithTimeout(ctx, 20*time.Second)
					started := time.Now()
					reader, err := completeQueryReaderOpen(qctx)
					if err != nil {
						stop()
						t.Fatal(err)
					}
					meter := &querywork.Meter{}
					done := meter.Connection(reader, "selected_file")
					got, queryErr := layoutMatrixRead(qctx, reader, "read_parquet("+bulkSQLLiteral(path)+")", selected)
					elapsed := time.Since(started).Seconds()
					done()
					closeErr := reader.Close()
					stop()
					work, workErr := meter.Take(ctx, "")
					exact := queryErr == nil && reflect.DeepEqual(want, got)
					t.Logf("layout_matrix_query %s", mustJSON(map[string]any{"rows": n, "group_size": groupSize, "selected": count, "spread": spread, "seconds": elapsed, "exact": exact, "work": work, "accounting_complete": workErr == nil}))
					if !exact || closeErr != nil || workErr != nil || elapsed >= 20 {
						t.Fatal("layout query", queryErr, closeErr, workErr)
					}
				}
			}
		}
	}
}
