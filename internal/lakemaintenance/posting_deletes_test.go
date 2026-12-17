package lakemaintenance

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPostingPositionDeletesBeforeSorting(t *testing.T) {
	for _, tc := range []struct {
		name, entries string
		expected      int64
		want          []string
		fail          bool
	}{
		{"duplicates_and_shared", "('source',1),('source',1),('other',0)", 4, []string{"a", "b", "d"}, false},
		{"other_file", "('other',0)", 4, []string{"a", "b", "c", "d"}, false},
		{"all_deleted", "('source',0),('source',1),('source',2),('source',3)", 4, nil, false},
		{"negative", "('source',-1)", 4, nil, true},
		{"outside", "('source',4)", 4, nil, true},
		{"null", "('source',NULL::BIGINT)", 4, nil, true},
		{"wrong_input_count", "('source',1)", 5, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			temp := t.TempDir()
			input, deletes, visible := filepath.Join(temp, "input.parquet"), filepath.Join(temp, "deletes.parquet"), filepath.Join(temp, "visible.parquet")
			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			// Deliberately unsorted. Position 1 is 'c', not 'b' as it would
			// be after sorting; deletion must precede sorting.
			for _, statement := range []string{
				"COPY (SELECT * FROM (VALUES ('d'),('c'),('a'),('b')) v(value_digest)) TO " + sqlLiteral(input) + " (FORMAT PARQUET)",
				"COPY (SELECT file_path,pos::BIGINT pos FROM (VALUES " + tc.entries + ") d(file_path,pos)) TO " + sqlLiteral(deletes) + " (FORMAT PARQUET)",
			} {
				if _, err = db.Exec(statement); err != nil {
					t.Fatal(err)
				}
			}
			n, err := filterPostingPositionDeletes(context.Background(), temp, input, "source", visible, []string{deletes}, tc.expected)
			if tc.fail {
				if err == nil {
					t.Fatal("invalid delete accepted")
				}
				return
			}
			if err != nil || n != int64(len(tc.want)) {
				t.Fatal(n, err)
			}
			rows, err := db.Query("SELECT value_digest FROM read_parquet(?) ORDER BY value_digest", visible)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var got []string
			for rows.Next() {
				var value string
				if err = rows.Scan(&value); err != nil {
					t.Fatal(err)
				}
				got = append(got, value)
			}
			if rows.Err() != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatal(got, tc.want, rows.Err())
			}
		})
	}
}
