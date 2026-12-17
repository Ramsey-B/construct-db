package lakerecords

import (
	"context"
	"database/sql"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

// Three values in two ranges. Editing one parent removes the sole widest
// parent, the last copy of x and the duplicate membership of y.
func TestDigestRanges(t *testing.T) {
	t.Run("original", func(t *testing.T) { checkDigestRanges(t, false, 63) })
	t.Run("compact", func(t *testing.T) { checkDigestRanges(t, true, 7) })
}

func TestDigestLayoutExpansion(t *testing.T) {
	c := digestCollection{Compact: true, Ranges: map[int]digestPair{0: {Values: BulkRegistrationFile{Rows: compactDigestRows}}}}
	if c.needsExpansion() {
		t.Fatal("expanded below the row group boundary")
	}
	c.Ranges[1] = digestPair{Values: BulkRegistrationFile{Rows: 1}}
	if !c.needsExpansion() {
		t.Fatal("failed to expand a growing collection")
	}
	c.Compact = false
	if c.needsExpansion() {
		t.Fatal("legacy 64-way manifest should not be rewritten")
	}
}

func checkDigestRanges(t *testing.T, compact bool, last int) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	b := rangeBuild{compact: compact, ctx: context.Background(), db: db, dir: t.TempDir(), source: fieldvalue.CountSummarySource{Coverage: fieldvalue.Coverage{IndexedRecords: 3}}}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	x, y, z := strings.Repeat("0", 64), "01"+strings.Repeat("1", 62), strings.Repeat("f", 64)
	must(b.exec("CREATE TEMP TABLE widths AS SELECT 'id' field_id,'string' value_type,w AS width,n AS parents FROM (VALUES(1,2),(2,1)) t(w,n)"))
	must(b.exec("CREATE TEMP TABLE refreshed AS SELECT 'id' field_id,'string' value_type,d AS value_digest,m AS memberships,n AS occurrences,false AS known_noise FROM (VALUES(?,1,2),(?,2,2),(?,1,1)) t(d,m,n)", x, y, z))
	must(b.rollup(nil))
	parts, err := b.split()
	must(err)
	if len(parts) != 2 || parts[0] == "" || parts[last] == "" {
		t.Fatal(parts)
	}
	prior := digestCollection{Compact: compact, Stats: BulkRegistrationFile{Source: filepath.Join(b.dir, "previous.parquet")}, Ranges: map[int]digestPair{0: {Values: BulkRegistrationFile{Source: parts[0], Rows: 2}}, last: {Values: BulkRegistrationFile{Source: "must-not-read", Rows: 1}}}}
	must(b.output(prior.Stats.Source, "FROM stats"))
	must(b.exec("DROP TABLE totals; DROP TABLE stats; DROP TABLE widths; DROP TABLE refreshed"))
	must(b.exec("CREATE TEMP TABLE edits AS SELECT 'id' field_id,'string' value_type,'a' record_id,d value_digest,false known_noise,n,-1 AS sign FROM (VALUES(?,2),(?,1)) t(d,n)", x, y))
	touched, err := b.delta(prior)
	must(err)
	if len(touched) != 1 || !touched[0] {
		t.Fatal(touched)
	}
	must(b.rollup(touched))
	must(b.check("SELECT abs(count(*)-1) FROM totals WHERE keyed_records=2 AND memberships=2 AND occurrences=2 AND max_values_per_record=1 AND duplicate_values=0 AND distinct_values=2 AND max_multiplicity=1"))
	must(b.check("SELECT abs(count(*)-1) FROM refreshed WHERE value_digest=? AND memberships=1 AND occurrences=1", y))
}

func TestRangeReplacementExactFiles(t *testing.T) {
	before := TableSnapshot{TableUUID: "test", SnapshotID: 35}
	kept := BulkRegistrationFile{Source: "kept", Rows: 5}
	old := digestFiles{"old": {Source: "old"}, "kept": kept}
	next := digestFiles{"new": {Source: "new"}, "kept": kept}
	calls := 0
	lake := MembershipProjectionLake{owned: func(_ context.Context, q bulkRegisterRequest) (int64, error) {
		calls++
		if q.Bootstrap || q.ExpectedSnapshot != 35 || q.ExpectedUUID != "test" || len(q.Files) != 1 || q.Files[0].Source != "new" || len(q.Removed) != 1 || q.Removed[0] != "old" {
			t.Fatalf("unexpected native change %+v", q)
		}
		return 36, nil
	}}
	cut, err := lake.replaceRanges(t.Context(), "table", before, old, next)
	if err != nil || cut.Snapshot != "36" {
		t.Fatal(cut, err)
	}
	cut, err = lake.replaceRanges(t.Context(), "table", before, old, old)
	if err != nil || cut.Snapshot != "35" || calls != 1 {
		t.Fatal(cut, err, calls)
	}
	next["kept"] = BulkRegistrationFile{Source: "kept", Rows: 6}
	if _, err = lake.replaceRanges(t.Context(), "table", before, old, next); err == nil || calls != 1 {
		t.Fatal("accepted a changed receipt for retained bytes")
	}
}

// The very same digest totals can be spread over different parents.
// No range should be opened even though the field maximum must change.
func TestDigestWidthsOnlyAndEmpty(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	b := rangeBuild{ctx: t.Context(), db: db, dir: t.TempDir(), source: fieldvalue.CountSummarySource{Coverage: fieldvalue.Coverage{IndexedRecords: 2}}}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	stats := filepath.Join(b.dir, "stats.parquet")
	must(b.output(stats, `SELECT 'id' field_id,'string' value_type,* FROM (VALUES
 (-1,2,1,0,0,0,0,0),(0,0,0,2,2,2,0,1)) t(part,width,parents,memberships,occurrences,distinct_values,duplicate_values,max_multiplicity)`))
	must(b.exec(`CREATE TEMP TABLE edits AS SELECT 'id' field_id, 'string' value_type, r record_id,
 repeat(d,64) value_digest,false known_noise,1 AS n,s AS sign FROM (VALUES
 ('a','0',-1),('a','1',-1),('a','0',1),('b','1',1)) t(r,d,s)`))
	touched, err := b.delta(digestCollection{Stats: BulkRegistrationFile{Source: stats}})
	must(err)
	if len(touched) != 0 {
		t.Fatal(touched)
	}
	must(b.rollup(touched))
	must(b.check("SELECT abs(count(*)-1) FROM totals WHERE keyed_records=2 AND memberships=2 AND max_values_per_record=1"))
	parts, err := b.split()
	must(err)
	if len(parts) != 0 {
		t.Fatal(parts)
	}
}

func TestDigestRecoveryRetainsOnlyVerifiedOverlap(t *testing.T) {
	shared := BulkRegistrationFile{Source: "shared", Rows: 2, Bytes: 135, ETag: "e", Digest: strings.Repeat("a", 64)}
	rebuilt := digestFiles{"shared": shared, "new": {Source: "new"}}
	current := digestFiles{}
	if current.reconcile("shared", 2, rebuilt) != nil || current["shared"] != shared || current.reconcile("obsolete", 3, rebuilt) != nil {
		t.Fatal(current)
	}
	if current.reconcile("shared", 2, rebuilt) == nil || (digestFiles{}).reconcile("shared", 3, rebuilt) == nil || (digestFiles{}).reconcile("new", 0, rebuilt) == nil {
		t.Fatal("unverified base accepted")
	}
	calls := 0
	l := MembershipProjectionLake{owned: func(_ context.Context, q bulkRegisterRequest) (int64, error) {
		calls++
		if q.Bootstrap || q.ExpectedSnapshot != 7 || len(q.Removed) != 1 || q.Removed[0] != "obsolete" || len(q.Files) != 1 || q.Files[0].Source != "new" {
			t.Fatalf("overlapping replacement: %+v", q)
		}
		return 8, nil
	}}
	h := TableSnapshot{TableUUID: "table", SnapshotID: 7}
	if _, err := l.replaceRanges(t.Context(), "values", h, current, rebuilt); err != nil || calls != 1 {
		t.Fatal(err, calls)
	}
}

func TestDigestRegistrationPagesRespectFooterBudget(t *testing.T) {
	files := digestFiles{}
	for i := 0; i < 137; i++ {
		path := strconv.Itoa(i)
		files[path] = BulkRegistrationFile{Source: path}
	}
	calls, received := 0, 0
	l := MembershipProjectionLake{owned: func(_ context.Context, q bulkRegisterRequest) (int64, error) {
		if q.ExpectedSnapshot != int64(calls) || q.Bootstrap != (calls == 0) || len(q.Files) > 64 {
			t.Fatal("bad registration page", calls)
		}
		calls++
		received += len(q.Files)
		return int64(calls), nil
	}}
	cut, err := l.replaceRanges(t.Context(), "values", TableSnapshot{TableUUID: "table"}, nil, files)
	if err != nil || received != len(files) || calls != 3 || cut.Snapshot != "3" {
		t.Fatal(err, calls, received, cut)
	}
}
