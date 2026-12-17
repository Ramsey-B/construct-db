package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

type reclaimManifestConnector struct {
	manifestConnector
	byList     map[string][]string
	byManifest map[string][]string
}

func (c *reclaimManifestConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *reclaimManifestConnector) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "manifest_path,") {
		c.manifests = c.byList[args[0].Value.(string)]
	} else if !strings.Contains(q, "SELECT size") {
		c.paths = c.byManifest[args[0].Value.(string)]
	}
	return c.manifestConnector.QueryContext(ctx, q, args)
}

func TestReclaimSharedListAndCompletePartition(t *testing.T) {
	base := manifestWalkFixture().Job.Selection.Base
	base.SnapshotID = 3
	prefix := "s3://bucket/table/metadata/"
	shared, dead := prefix+"shared.avro", prefix+"dead.avro"
	leaf := prefix + "shared-manifest.avro"
	var m retentionMetadata
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{"snapshots":[
	{"snapshot-id":1,"manifest-list":%q},{"snapshot-id":2,"manifest-list":%q},
	{"snapshot-id":3,"manifest-list":%q}]}`, shared, dead, shared)), &m); err != nil {
		t.Fatal(err)
	}
	for _, budget := range []int{maxRetentionMetadataBytes, 1} {
		c := &reclaimManifestConnector{byList: map[string][]string{shared: {leaf}, dead: {leaf}}, byManifest: map[string][]string{leaf: {"s3://bucket/table/data/live.parquet"}}}
		db := sql.OpenDB(c)
		expire := []int64{1, 2}
		got, n, err := fieldValueReclaimManifestSelection(t.Context(), db, base, m, expire, []int64{3}, budget, true)
		if err != nil || n != 2 || !slices.Equal(got, []string{dead}) {
			t.Fatal(budget, got, n, err)
		}
		for _, bad := range [][]int64{nil, {1}, {9}} {
			if _, _, err := fieldValueReclaimManifestSelection(t.Context(), db, base, m, expire, bad, budget, true); !errors.Is(err, ErrEvidence) {
				t.Fatal("incomplete partition", bad, err)
			}
		}
		db.Close()
	}
}

func TestFieldValueReclaimSharedManifestProof(t *testing.T) {
	for _, mode := range []string{"last-retained-reference", "same-manifest-both-phases", "truncated-manifest", "inventory-budget-fallback"} {
		t.Run(mode, func(t *testing.T) {
			base := manifestWalkFixture().Job.Selection.Base
			base.SnapshotID = 321
			prefix := "s3://bucket/table/metadata/"
			payload := "s3://bucket/table/data/"
			candidate, shared, tail := prefix+"candidate.avro", prefix+"shared.avro", prefix+"tail.avro"
			c := &reclaimManifestConnector{byList: map[string][]string{}, byManifest: map[string][]string{
				candidate: {payload + "dead.parquet", payload + "keep.parquet", payload + "last.parquet"},
				shared:    {payload + "keep.parquet"}, tail: {payload + "last.parquet"},
			}}
			var snapshots []map[string]any
			var retain []int64
			for id := int64(1); id <= 321; id++ {
				list := fmt.Sprintf("%slist-%d.avro", prefix, id)
				snapshots = append(snapshots, map[string]any{"snapshot-id": id, "manifest-list": list})
				c.byList[list] = []string{shared}
				if id == 1 {
					c.byList[list] = []string{candidate}
				} else {
					retain = append(retain, id)
				}
				if id == 321 {
					c.byList[list] = []string{shared, tail}
				}
				if mode == "same-manifest-both-phases" {
					c.byList[list] = []string{candidate}
				}
			}
			if mode == "truncated-manifest" {
				c.fail = errors.New("truncated Avro")
			}
			wire, _ := json.Marshal(map[string]any{"snapshots": snapshots})
			var metadata retentionMetadata
			if err := json.Unmarshal(wire, &metadata); err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(c)
			defer db.Close()
			budget := maxRetentionMetadataBytes
			if mode == "inventory-budget-fallback" {
				budget = 1
			}
			paths, err := fieldValueReclaimManifestCandidatesBudget(context.Background(), db, base, metadata, []int64{1}, retain, budget)
			if mode == "truncated-manifest" {
				if err == nil || len(paths) != 0 {
					t.Fatal("partial deletion proof", paths, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "same-manifest-both-phases" {
				if !slices.Equal(paths, []string{prefix + "list-1.avro"}) || c.entryQueries != 0 || c.listQueries != 2 {
					t.Fatal("shared immutable manifest payload was reopened", paths, c.entryQueries)
				}
				return
			}
			wantLists := 321
			if mode == "inventory-budget-fallback" {
				wantLists++
			}
			if !slices.Equal(paths, []string{payload + "dead.parquet", candidate, prefix + "list-1.avro"}) || c.entryQueries != 3 || c.listQueries != wantLists {
				t.Fatal("shared manifest reread or retained reference lost", paths, c.entryQueries, c.listQueries)
			}
		})
	}
}

// Retained immutable metadata makes the comparison independent of current
// catalog heads. This diagnostic never expires a snapshot or deletes a file.
func TestFieldValueReclaimBucketProof(t *testing.T) {
	path := os.Getenv("FIELDVALUE_RECLAIM_PLAN")
	if path == "" {
		t.Skip("explicit retained bucket cleanup plan required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var job CleanupJob
	if err = json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var expected []string
	for _, mode := range []string{"streaming", "identity-pruned"} {
		db, e := preparedDecisionOpen(ctx)
		if e != nil {
			t.Fatal(e)
		}
		for _, statement := range []string{"LOAD avro", "SET httpfs_connection_caching=true", "CALL enable_logging('HTTP')"} {
			if _, e = db.ExecContext(ctx, statement); e != nil {
				db.Close()
				t.Fatal(e)
			}
		}
		budget := maxRetentionMetadataBytes
		metadata, e := readRetentionMetadata(ctx, db, job.Selection.Base, &budget)
		if e != nil {
			db.Close()
			t.Fatal(e)
		}
		if _, e = db.ExecContext(ctx, "CALL truncate_duckdb_logs()"); e != nil {
			db.Close()
			t.Fatal(e)
		}
		started := time.Now()
		var paths []string
		if mode == "streaming" {
			w, e := fieldValueReclaimWalk(job.Selection.Base, metadata, job.Selection.ExpireSnapshots, job.Selection.RetainedSnapshots)
			if e != nil {
				db.Close()
				t.Fatal(e)
			}
			paths, e = fieldValueReclaimStreamWalk(ctx, db, w, job.Selection.ExpireSnapshots, job.Selection.RetainedSnapshots, 0)
			err = e
		} else {
			paths, err = fieldValueReclaimManifestCandidates(ctx, db, job.Selection.Base, metadata, job.Selection.ExpireSnapshots, job.Selection.RetainedSnapshots)
		}
		elapsed := time.Since(started)
		if err != nil {
			db.Close()
			t.Fatal(err)
		}
		var gets int
		e = db.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_logs_parsed('HTTP') WHERE upper(request.type::VARCHAR)='GET'").Scan(&gets)
		db.Close()
		if e != nil {
			t.Fatal(e)
		}
		t.Logf("mode=%s elapsed=%s get_requests=%d candidates=%d expired_snapshots=%d retained_snapshots=%d", mode, elapsed, gets, len(paths), len(job.Selection.ExpireSnapshots), len(job.Selection.RetainedSnapshots))
		if mode == "streaming" {
			expected = paths
		} else if !slices.Equal(paths, expected) {
			t.Fatal("deletion proof changed", paths, expected)
		}
	}
}

func TestFieldValueReclaimManifestGraphOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(47039))
	for trial := 0; trial < 48; trial++ {
		base := manifestWalkFixture().Job.Selection.Base
		base.SnapshotID = 12
		prefix := "s3://bucket/table/metadata/"
		c := &reclaimManifestConnector{byList: map[string][]string{}, byManifest: map[string][]string{}}
		var manifests []string
		for m := 0; m < 16; m++ {
			name := fmt.Sprintf("%sm%02d.avro", prefix, m)
			manifests = append(manifests, name)
			files := map[string]bool{}
			for n := 0; n < 4; n++ {
				files[fmt.Sprintf("s3://bucket/table/data/f%02d.parquet", rng.Intn(48))] = true
			}
			for f := range files {
				c.byManifest[name] = append(c.byManifest[name], f)
			}
			sort.Strings(c.byManifest[name])
		}
		var snapshots []map[string]any
		var expire, retain []int64
		old, live := map[string]bool{}, map[string]bool{}
		for id := int64(1); id <= 12; id++ {
			list := fmt.Sprintf("%slist-%02d.avro", prefix, id)
			snapshots = append(snapshots, map[string]any{"snapshot-id": id, "manifest-list": list})
			c.byList[list] = []string{}
			target := live
			if id <= 4 {
				expire = append(expire, id)
				target = old
			} else {
				retain = append(retain, id)
			}
			target[list] = true
			for m, name := range manifests {
				if rng.Intn(5) != 0 || id > 4 && trial%2 == 0 && m%2 == 1 {
					continue
				}
				c.byList[list] = append(c.byList[list], name)
				target[name] = true
				for _, f := range c.byManifest[name] {
					target[f] = true
				}
			}
		}
		var want []string
		for f := range old {
			if !live[f] {
				want = append(want, f)
			}
		}
		sort.Strings(want)
		wire, _ := json.Marshal(map[string]any{"snapshots": snapshots})
		var metadata retentionMetadata
		if err := json.Unmarshal(wire, &metadata); err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(c)
		got, err := fieldValueReclaimManifestCandidates(context.Background(), db, base, metadata, expire, retain)
		db.Close()
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("trial=%d got=%v want=%v err=%v", trial, got, want, err)
		}
	}
}

func TestFieldValueReclaimSelectionPreservesDeferredReferences(t *testing.T) {
	for _, budget := range []int{maxRetentionMetadataBytes, 1} {
		t.Run(fmt.Sprintf("inventory-%d", budget), func(t *testing.T) {
			base := manifestWalkFixture().Job.Selection.Base
			base.SnapshotID = 6
			prefix := "s3://bucket/table/metadata/"
			c := &reclaimManifestConnector{byList: map[string][]string{}, byManifest: map[string][]string{}}
			shared := prefix + "shared.avro"
			c.byManifest[shared] = []string{"s3://bucket/table/data/deferred-shared.parquet"}
			var snapshots []map[string]any
			perSnapshot := map[int64]map[string]bool{}
			for id := int64(1); id <= 6; id++ {
				list := fmt.Sprintf("%slist-%d.avro", prefix, id)
				manifest := fmt.Sprintf("%sm%d.avro", prefix, id)
				snapshots = append(snapshots, map[string]any{"snapshot-id": id, "manifest-list": list})
				c.byList[list] = []string{manifest}
				if id <= 5 {
					for f := 0; f < 800; f++ {
						c.byManifest[manifest] = append(c.byManifest[manifest], fmt.Sprintf("s3://bucket/table/data/%d-%04d.parquet", id, f))
					}
				} else {
					c.byManifest[manifest] = []string{"s3://bucket/table/data/1-0000.parquet"}
				}
				if id == 1 || id == 5 {
					c.byList[list] = append(c.byList[list], shared)
				}
				if id == 2 || id == 5 {
					c.byManifest[manifest] = append(c.byManifest[manifest], "s3://bucket/table/data/deferred-other-manifest.parquet")
				}
				sort.Strings(c.byManifest[manifest])
				perSnapshot[id] = map[string]bool{list: true}
				for _, m := range c.byList[list] {
					perSnapshot[id][m] = true
					for _, f := range c.byManifest[m] {
						perSnapshot[id][f] = true
					}
				}
			}
			wire, _ := json.Marshal(map[string]any{"snapshots": snapshots})
			var metadata retentionMetadata
			if err := json.Unmarshal(wire, &metadata); err != nil {
				t.Fatal(err)
			}
			db := sql.OpenDB(c)
			defer db.Close()
			got, n, err := fieldValueReclaimManifestSelection(context.Background(), db, base, metadata, []int64{1, 2, 3, 4, 5}, []int64{6}, budget, true)
			if err != nil || n != 2 {
				t.Fatal("did not split oversized selection", n, len(got), err)
			}
			// Independent snapshot-set oracle includes every newly deferred snapshot.
			old, live := map[string]bool{}, map[string]bool{}
			for id, files := range perSnapshot {
				target := live
				if id <= int64(n) {
					target = old
				}
				for f := range files {
					target[f] = true
				}
			}
			var want []string
			for f := range old {
				if !live[f] {
					want = append(want, f)
				}
			}
			sort.Strings(want)
			if !slices.Equal(got, want) {
				t.Fatal("deferred file protection changed", len(got), len(want))
			}
			if budget == maxRetentionMetadataBytes && c.entryQueries != 7 {
				t.Fatal("selection repeated manifest payload scans", c.entryQueries)
			}
		})
	}
}

// Replays a failed cleanup selection without authorizing deletion. The selected
// prefix is checked against a separate full streaming subtraction that treats
// every deferred snapshot as retained.
func TestFieldValueReclaimBucketSelection(t *testing.T) {
	path := os.Getenv("FIELDVALUE_RECLAIM_PLAN")
	if path == "" {
		t.Skip("explicit retained bucket cleanup plan required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var job CleanupJob
	if err = json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{"LOAD avro", "SET httpfs_connection_caching=true", "CALL enable_logging('HTTP')"} {
		if _, err = db.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	budget := maxRetentionMetadataBytes
	metadata, err := readRetentionMetadata(ctx, db, job.Selection.Base, &budget)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "CALL truncate_duckdb_logs()"); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	paths, n, err := fieldValueReclaimManifestSelection(ctx, db, job.Selection.Base, metadata, job.Selection.ExpireSnapshots, job.Selection.RetainedSnapshots, maxRetentionMetadataBytes, true)
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	var gets int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_logs_parsed('HTTP') WHERE upper(request.type::VARCHAR)='GET'").Scan(&gets); err != nil {
		t.Fatal(err)
	}
	if n < 1 || n > len(job.Selection.ExpireSnapshots) || len(paths) > maxCleanupObjectBinding {
		t.Fatal("invalid bounded selection", n, len(paths))
	}
	retain := append(slices.Clone(job.Selection.RetainedSnapshots), job.Selection.ExpireSnapshots[n:]...)
	w, err := fieldValueReclaimWalk(job.Selection.Base, metadata, job.Selection.ExpireSnapshots[:n], retain)
	if err != nil {
		t.Fatal(err)
	}
	want, err := fieldValueReclaimStreamWalk(ctx, db, w, job.Selection.ExpireSnapshots[:n], retain, 0)
	if err != nil || !slices.Equal(paths, want) {
		t.Fatal("selected prefix disagrees with exact streaming proof", len(paths), len(want), err)
	}
	t.Logf("selected_snapshots=%d proposed_snapshots=%d candidates=%d selection_elapsed=%s get_requests=%d exact_streaming_parity=true", n, len(job.Selection.ExpireSnapshots), len(paths), elapsed, gets)
}

func fieldValueReclaimManifestCandidates(ctx context.Context, db *sql.DB, base TableSnapshot, metadata retentionMetadata, expire, retain []int64) ([]string, error) {
	return fieldValueReclaimManifestCandidatesBudget(ctx, db, base, metadata, expire, retain, maxRetentionMetadataBytes)
}

func fieldValueReclaimManifestCandidatesBudget(ctx context.Context, db *sql.DB, base TableSnapshot, metadata retentionMetadata, expire, retain []int64, budget int) ([]string, error) {
	paths, _, err := fieldValueReclaimManifestSelection(ctx, db, base, metadata, expire, retain, budget, false)
	return paths, err
}

func fieldValueReclaimStreamWalk(ctx context.Context, db *sql.DB, w retentionWalk, expire, retain []int64, observations int) ([]string, error) {
	paths, _, err := fieldValueReclaimStreamSelection(ctx, db, w, expire, retain, observations, false)
	return paths, err
}
