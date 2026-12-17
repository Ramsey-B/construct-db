package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
	"jsonstorage/internal/testutil/querywork"
)

// Inspect physical pruning granularity without rerunning the rejected query or
// rewriting its retained files. This is layout evidence, not a performance pass.
func TestCompleteQueryRetainedLayout(t *testing.T) {
	ns := os.Getenv("QUERY_LAYOUT_NAMESPACE")
	if ns == "" {
		t.Skip("explicit retained layout inspection")
	}
	if !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(ns) {
		t.Fatal("invalid namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, ns, "", ns, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.reader.ReleaseCut(context.Background(), cut); err != nil {
			t.Error(err)
		}
	}()
	use, err := f.reader.beginCutExecution(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.reader.finishCutExecution(cut, use); err != nil {
			t.Error(err)
		}
	}()
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"assets", "people", "teams"} {
		a := cut.tables[name].projectionArtifact
		if a == nil {
			t.Fatal("no published artifact")
		}
		rows, err := db.QueryContext(ctx, "SELECT location FROM read_parquet(?) ORDER BY ordinal", a.Location)
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		for rows.Next() {
			var path string
			if err := rows.Scan(&path); err != nil {
				t.Fatal(err)
			}
			paths = append(paths, path)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil || int64(len(paths)) != a.FileCount {
			t.Fatal("manifest inventory", err)
		}
		var groups, total, smallest, largest int64
		for _, path := range paths {
			var n, count, low, high int64
			if err := db.QueryRowContext(ctx, `SELECT count(*),sum(row_group_num_rows),min(row_group_num_rows),max(row_group_num_rows) FROM parquet_metadata(?) WHERE path_in_schema='record_id'`, path).Scan(&n, &count, &low, &high); err != nil {
				t.Fatal(err)
			}
			groups += n
			total += count
			if smallest == 0 || low < smallest {
				smallest = low
			}
			if high > largest {
				largest = high
			}
		}
		if total != a.RowCount {
			t.Fatal("footer population differs from publication")
		}
		t.Logf("complete_cost_physical_layout %s", mustJSON(map[string]any{"namespace": ns, "collection": name, "files": len(paths), "row_groups": groups, "rows": total, "smallest_row_group": smallest, "largest_row_group": largest}))
	}
}

// Read-only decomposition, not a performance qualification. Use the real
// publication and posting coverage for the retained source. The larger test
// deadline lets both stages finish so timeout attribution is not guessed.
func TestSelectedJoinReadDiagnostic(t *testing.T) {
	ns := os.Getenv("QUERY_JOIN_READ_NAMESPACE")
	if ns == "" {
		t.Skip("explicit retained-source diagnostic")
	}
	if !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(ns) {
		t.Fatal("invalid namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, ns, "", ns, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	cut, err = f.reader.withPublishedFieldContracts(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	use, err := f.reader.beginCutExecution(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.finishCutExecution(cut, use)
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cat, _, _ := querytest.PlanFixture()
	ids := []string{}
	for _, id := range []string{"a1", "a2", "a3", "a5", "a6"} {
		ids = append(ids, id+"/cfcd208495d565ef66e7dff9f98764da")
	}
	for _, hop := range []struct {
		from, to, source, target string
		values, records          int
	}{
		{"assets", "people", "user", "principal", 7, 2},
		{"people", "teams", "team", "code", 2, 2},
	} {
		sort.Strings(ids)
		meter := &querywork.Meter{}
		done := meter.Connection(db, "source_values")
		started := time.Now()
		values, complete, err := readSelectionValues(ctx, db, "tenant", hop.from, cut.tables[hop.from], cat.Collections[hop.from].Fields[hop.source], ids, f.admission)
		elapsed := time.Since(started).Seconds()
		done()
		work, workErr := meter.Take(ctx, "")
		t.Logf("join_read_diagnostic %s", mustJSON(map[string]any{"from": hop.from, "stage": "source_values", "seconds": elapsed, "work": work, "complete": complete, "values": len(values), "error": preparedDecisionError(err)}))
		if err != nil || workErr != nil || !complete || len(values) != hop.values {
			t.Fatal(err, workErr, values, complete)
		}
		// Paired physical alternative, still diagnostic-only: existing occurrence
		// columns contain the tenant-keyed equality digest for this exact field.
		sourceID, e := selectionFieldID("tenant", hop.from, cat.Collections[hop.from].Fields[hop.source])
		if e != nil {
			t.Fatal(e)
		}
		sourceScope := fieldvalue.Scope{Tenant: "tenant", Namespace: ns, Collection: hop.from}
		sourceCut, e := f.admission.captureFieldValueCut(ctx, sourceScope, f.reader.postingReader.load, false, sourceID)
		if e != nil {
			t.Fatal(e)
		}
		defer f.admission.ReleaseFieldValueCut(context.Background(), sourceCut)
		if !sourceCut.Coverage.Complete() || sourceCut.Coverage.Source.TableUUID != cut.tables[hop.from].TableUUID || sourceCut.Coverage.Source.Snapshot != fmt.Sprint(cut.tables[hop.from].SnapshotID) {
			t.Fatal("source coverage mismatch")
		}
		done = meter.Connection(db, "source_occurrences")
		started = time.Now()
		var indexed []string
		e = f.admission.UseFieldValueCut(ctx, sourceCut, func(ctx context.Context, s TableSnapshot) error {
			args := []any{s.MetadataLocation, s.SnapshotID, "tenant", ns, hop.from, sourceID, "string", sourceCut.Coverage.DigestKeyID}
			for _, id := range ids {
				args = append(args, id)
			}
			args = append(args, ids[0], ids[len(ids)-1])
			rows, e := db.QueryContext(ctx, `SELECT value_digest FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=? AND digest_key_id=? AND record_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+`) AND record_id>=? AND record_id<=? LIMIT 257`, args...)
			if e != nil {
				return e
			}
			defer rows.Close()
			for rows.Next() {
				var d string
				if e = rows.Scan(&d); e != nil {
					return e
				}
				indexed = append(indexed, d)
			}
			return rows.Err()
		})
		elapsed = time.Since(started).Seconds()
		done()
		work, workErr = meter.Take(ctx, "")
		expectedDigests := map[string]bool{}
		for _, value := range values {
			d, e := f.reader.postingReader.EqualityDigest("tenant", "string", value)
			if e != nil {
				t.Fatal(e)
			}
			expectedDigests[d] = true
		}
		actualDigests := map[string]bool{}
		for _, d := range indexed {
			if !expectedDigests[d] {
				t.Fatal("unexpected source digest")
			}
			actualDigests[d] = true
		}
		t.Logf("join_read_diagnostic %s", mustJSON(map[string]any{"from": hop.from, "stage": "source_occurrences", "seconds": elapsed, "work": work, "digests": len(indexed), "error": preparedDecisionError(e)}))
		if e != nil || workErr != nil || len(actualDigests) != len(expectedDigests) {
			t.Fatal(e, workErr, "digest oracle mismatch")
		}
		target := cat.Collections[hop.to].Fields[hop.target]
		fieldID, err := selectionFieldID("tenant", hop.to, target)
		if err != nil {
			t.Fatal(err)
		}
		scope := fieldvalue.Scope{Tenant: "tenant", Namespace: ns, Collection: hop.to}
		index, err := f.admission.captureFieldValueCut(ctx, scope, f.reader.postingReader.load, true, fieldID)
		if err != nil {
			t.Fatal(err)
		}
		defer f.admission.ReleaseFieldValueCut(context.Background(), index)
		if !index.Coverage.Complete() || index.Coverage.Source.TableUUID != cut.tables[hop.to].TableUUID || index.Coverage.Source.Snapshot != fmt.Sprint(cut.tables[hop.to].SnapshotID) {
			t.Fatal("coverage mismatch")
		}
		var digests []string
		seen := map[string]bool{}
		for _, v := range values {
			digest, err := f.reader.postingReader.EqualityDigest("tenant", target.Type, v)
			if err != nil {
				t.Fatal(err)
			}
			if !seen[digest] {
				digests = append(digests, digest)
				seen[digest] = true
			}
		}
		done = meter.Connection(db, "target_postings")
		started = time.Now()
		err = f.admission.UseFieldValueCut(ctx, index, func(ctx context.Context, s TableSnapshot) error {
			ids, complete, err = readPostingSelections(ctx, db, s, scope, fieldID, target.Type, digests, index.Coverage.DigestKeyID)
			return err
		})
		elapsed = time.Since(started).Seconds()
		done()
		work, workErr = meter.Take(ctx, "")
		t.Logf("join_read_diagnostic %s", mustJSON(map[string]any{"from": hop.from, "stage": "target_postings", "seconds": elapsed, "work": work, "complete": complete, "probes": len(digests), "records": len(ids), "error": preparedDecisionError(err)}))
		if err != nil || workErr != nil || !complete || len(ids) != hop.records || len(ids) > queryspec.MaxSelectionRecords {
			t.Fatal(err, workErr, ids, complete)
		}
	}
}
