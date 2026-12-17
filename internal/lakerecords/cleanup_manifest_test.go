package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

type manifestConnector struct {
	claimConnector
	paths            []string
	fail             error
	invalid, deleted bool
	entryQueries     int
	manifests        []string
	listQueries      int
}

func (c *manifestConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *manifestConnector) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "SELECT size") {
		return &claimRows{[]string{"size"}, []driver.Value{int64(100)}}, nil
	}
	if strings.Contains(q, "manifest_path,") {
		c.listQueries++
		rows := &manifestRows{columns: []string{"path", "length", "content"}}
		files := c.manifests
		if files == nil {
			files = []string{"s3://bucket/table/metadata/one.avro"}
		}
		for _, p := range files {
			if p > args[1].Value.(string) {
				rows.values = append(rows.values, []driver.Value{p, int64(100), int64(0)})
				if len(rows.values) == 129 {
					break
				}
			}
		}
		return rows, nil
	}
	c.entryQueries++
	after, limit := args[1].Value.(string), int(args[2].Value.(int64))
	rows := &manifestRows{columns: []string{"path", "invalid", "live"}, fail: c.fail}
	for _, p := range c.paths {
		if p > after {
			rows.values = append(rows.values, []driver.Value{p, c.invalid, !c.deleted})
			if len(rows.values) == limit {
				break
			}
		}
	}
	return rows, nil
}

func TestRetentionManifestListPaging(t *testing.T) {
	c := &manifestConnector{}
	for i := 0; i < 1100; i++ {
		c.manifests = append(c.manifests, fmt.Sprintf("s3://bucket/table/metadata/%04d.avro", i))
	}
	db := sql.OpenDB(c)
	defer db.Close()
	w := manifestWalkFixture()
	seen := 0
	for turns := 0; !w.complete(); turns++ {
		if turns > 6 {
			t.Fatal("manifest list stalled")
		}
		entries, metadata := 0, maxRetentionMetadataBytes
		paths, _, e := w.manifestPage(context.Background(), db, &entries, &metadata, func(retentionManifest, bool) (bool, error) { seen++; return true, nil }, func(retentionManifest, bool) { t.Fatal("seen manifest reopened") })
		if e != nil || len(paths) != 0 || !w.validProgress() {
			t.Fatal(w, e)
		}
	}
	if seen != 2200 || c.entryQueries != 0 || c.listQueries != 18 {
		t.Fatal("manifest boundary skipped or repeated", seen, c.entryQueries, c.listQueries)
	}
}

type manifestRows struct {
	columns []string
	values  [][]driver.Value
	fail    error
}

func (r *manifestRows) Columns() []string { return r.columns }
func (r *manifestRows) Close() error      { return nil }
func (r *manifestRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		if r.fail != nil {
			return r.fail
		}
		return io.EOF
	}
	copy(dest, r.values[0])
	r.values = r.values[1:]
	return nil
}

func manifestWalkFixture() retentionWalk {
	base := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://bucket/table/metadata/base.metadata.json", SnapshotID: 2}
	return retentionWalk{Version: 2, Job: CleanupJob{Selection: RetentionSelection{Base: base}}, Scans: []TableSnapshot{base, base}, Lists: []string{"s3://bucket/table/metadata/list.avro", "s3://bucket/table/metadata/list.avro"}, CandidateScans: 1}
}

func TestRetentionManifestPages(t *testing.T) {
	c := &manifestConnector{}
	for i := 0; i < 9001; i++ {
		c.paths = append(c.paths, fmt.Sprintf("s3://bucket/table/data/%05d-%s.parquet", i, strings.Repeat("x", 480)))
	}
	db := sql.OpenDB(c)
	defer db.Close()
	w := manifestWalkFixture()
	seen := map[string]bool{}
	check := func(m retentionManifest, candidate bool) (bool, error) {
		return seen[fmt.Sprint(candidate)+m.Path], nil
	}
	mark := func(m retentionManifest, candidate bool) { seen[fmt.Sprint(candidate)+m.Path] = true }
	totals := map[bool]int{}
	pages := 0
	for !w.complete() {
		entries, metadata := 0, maxRetentionMetadataBytes
		paths, candidate, e := w.manifestPage(context.Background(), db, &entries, &metadata, check, mark)
		if e != nil {
			t.Fatal(e)
		}
		bytes := 0
		for _, p := range paths {
			bytes += len(p)
		}
		if entries > 1024 || bytes > 256<<10 {
			t.Fatal("oversized page", entries, bytes)
		}
		totals[candidate] += len(paths)
		pages++
		if pages > 100 {
			t.Fatal("no progress")
		}
		wire, _ := json.Marshal(w)
		if len(wire) > 4096 {
			t.Fatal("payload paths in checkpoint", len(wire))
		}
		var restored retentionWalk
		if json.Unmarshal(wire, &restored) != nil || !restored.validProgress() {
			t.Fatal("invalid checkpoint")
		}
		w = restored
	}
	if totals[true] != 9001 || totals[false] != 9001 || len(seen) != 2 {
		t.Fatal(totals, seen)
	}
}

func TestRetentionManifestRefusesPartialPage(t *testing.T) {
	for _, mode := range []string{"row-error", "invalid-status", "wrong-table", "size-budget", "deleted-only", "seen"} {
		t.Run(mode, func(t *testing.T) {
			c := &manifestConnector{paths: []string{"s3://bucket/table/data/a.parquet", "s3://bucket/table/data/b.parquet"}}
			if mode == "row-error" {
				c.fail = errors.New("truncated Avro")
			}
			if mode == "invalid-status" {
				c.invalid = true
			}
			if mode == "wrong-table" {
				c.paths[1] = "s3://other/table/data/b.parquet"
			}
			if mode == "deleted-only" {
				c.deleted = true
			}
			db := sql.OpenDB(c)
			defer db.Close()
			w := manifestWalkFixture()
			entries, metadata := 0, maxRetentionMetadataBytes
			if mode == "size-budget" {
				metadata = 150
			}
			marked := 0
			p, _, e := w.manifestPage(context.Background(), db, &entries, &metadata, func(retentionManifest, bool) (bool, error) { return mode == "seen", nil }, func(retentionManifest, bool) { marked++ })
			if mode == "deleted-only" {
				if e != nil || len(p) != 0 || entries != 2 || marked != 1 {
					t.Fatal(p, entries, marked, e)
				}
				return
			}
			if mode == "seen" {
				if e != nil || len(p) != 0 || c.entryQueries != 0 || w.ScanCursor != 1 {
					t.Fatal(w, e)
				}
				return
			}
			if e == nil || len(p) != 0 || entries != 0 || w.Cursor != 0 || marked != 0 {
				t.Fatal("partial proof escaped", w, p, entries, marked, e)
			}
		})
	}
}

func TestRetentionManifestAddressesAndModes(t *testing.T) {
	base := "s3://bucket/table/metadata/base.metadata.json"
	for _, p := range []string{"s3://other/table/metadata/a.avro", "s3://bucket/other/metadata/a.avro", "s3://bucket/table/metadata/../a.avro", "s3://bucket/table/metadata/a*.avro", "s3://bucket/table/metadata/a.avro?", "s3://bucket/table/metadata/a.avro#x", "file:///table/metadata/a.avro"} {
		if retentionAvroPath(base, p) {
			t.Fatal("unsafe address", p)
		}
	}
	if !retentionAvroPath(base, "s3://bucket/table/metadata/a.avro") {
		t.Fatal("canonical address refused")
	}
	for _, s := range []RetentionSelection{{Reachability: "unknown"}, {Reachability: "manifest-pages-v1"}, {Reachability: "manifest-pages-v1", RetainedFiles: -1, RetainedPaths: []string{"p"}}, {RetainedFiles: -1}} {
		if validReachability(s) {
			t.Fatal("invalid proof mode", s)
		}
	}
	if !validReachability(RetentionSelection{Reachability: "manifest-pages-v1", RetainedFiles: -1}) || !validReachability(RetentionSelection{}) {
		t.Fatal("valid proof mode refused")
	}
	w := manifestWalkFixture()
	w.Pending = []retentionManifest{{"s3://other/metadata/x.avro", 10}}
	if w.validProgress() {
		t.Fatal("unvalidated pending manifest")
	}
	w = manifestWalkFixture()
	w.EntryAfter = "s3://bucket/table/data/a.parquet"
	if w.validProgress() {
		t.Fatal("orphaned entry cursor")
	}
	data, n := cleanupPathRows([]string{"a", "a", "b"})
	var rows []map[string]string
	if json.Unmarshal(data, &rows) != nil || n != 2 || len(rows) != 2 || rows[0]["path_hash"] != hashString("a") {
		t.Fatal("incorrect exact path dedup", string(data), n)
	}
}
