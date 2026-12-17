package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestQueryRawValidator(t *testing.T) {
	exec := (&queryRawValidator{}).Executor().RowContextExecutor
	for _, raw := range []string{"", `null`, `{"x":9007199254740993}`, `{"x":1,"x":2}`, `{"x":}`, `{} []`, `"\uD800"`, `"\uZZZZ"`, `"\x00"`, "\"\xff\"", "\"\x00\"", `"` + strings.Repeat("a", 65536) + `"`, strings.Repeat("[", 10001) + "0" + strings.Repeat("]", 10001)} {
		hash := sha256.Sum256([]byte(raw))
		for _, deleted := range []bool{true, false} {
			for _, digest := range []string{hex.EncodeToString(hash[:]), "wrong", strings.ToUpper(hex.EncodeToString(hash[:]))} {
				want := digest == hex.EncodeToString(hash[:]) && ((deleted && raw == "") || (!deleted && utf8.ValidString(raw) && json.Valid([]byte(raw))))
				got, err := exec(context.Background(), []driver.Value{[]byte(raw), digest, deleted})
				if err != nil || got != want {
					t.Fatalf("len=%d deleted=%t got=%v want=%t err=%v", len(raw), deleted, got, want, err)
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := exec(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestQueryRawDigest(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for i := 0; i < 2; i++ {
		if err := ensureQueryRawDigest(context.Background(), db); err != nil {
			t.Fatal("idempotent registration", err)
		}
	}
	for _, raw := range [][]byte{nil, {}, []byte("abc"), []byte(" \n{\"x\":\"é\"}\n"), {0, 255, 128, 0, 13, 10}, []byte(strings.Repeat("0123456789abcdef", 65536))} {
		var native, got sql.NullString
		if err := db.QueryRow("SELECT sha256(?::BLOB),lake_raw_sha256(?::BLOB)", raw, raw).Scan(&native, &got); err != nil || native != got {
			t.Fatalf("digest differs for %d bytes: %v", len(raw), err)
		}
		if raw != nil {
			h := sha256.Sum256(raw)
			if !got.Valid || got.String != hex.EncodeToString(h[:]) {
				t.Fatal("digest encoding")
			}
		}
	}
	var null bool
	if err := db.QueryRow("SELECT lake_raw_sha256(NULL::BLOB) IS NULL").Scan(&null); err != nil || !null {
		t.Fatal("null digest must remain null", err)
	}
	exec := (&queryRawDigest{}).Executor().RowContextExecutor
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := exec(ctx, []driver.Value{[]byte("abc")}); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled digest", err)
	}
	if got, err := exec(context.Background(), []driver.Value{nil}); err != nil || got != nil {
		t.Fatal("nil input", got, err)
	}
}

func TestQueryRawValidatorSQLNulls(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := ensureQueryRawValidator(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	for _, expr := range []string{"NULL,sha256('null'),false", "encode('null'),NULL,false", "encode('null'),sha256('null'),NULL", "encode(''),sha256(''),false", "encode('null'),sha256('null'),true"} {
		var blocked bool
		if err := db.QueryRow("SELECT lake_raw_valid(" + expr + ") IS DISTINCT FROM TRUE").Scan(&blocked); err != nil || !blocked {
			t.Fatal(expr, blocked, err)
		}
	}
}

func FuzzQueryRawValidator(f *testing.F) {
	for _, raw := range []string{`null`, `{"x":[1,true,"value"]}`, `"\uD800"`, `"\u00g0"`, "\xff", `{"x":1,}`, `"` + strings.Repeat("a", 65536) + `"`} {
		f.Add([]byte(raw), false, false)
	}
	exec := (&queryRawValidator{}).Executor().RowContextExecutor
	f.Fuzz(func(t *testing.T, raw []byte, deleted, corrupt bool) {
		h := sha256.Sum256(raw)
		digest := hex.EncodeToString(h[:])
		if corrupt {
			digest = "x" + digest[1:]
		}
		want := !corrupt && ((deleted && len(raw) == 0) || (!deleted && utf8.Valid(raw) && json.Valid(raw)))
		got, err := exec(context.Background(), []driver.Value{raw, digest, deleted})
		if err != nil || got != want {
			t.Fatal(got, want, err)
		}
	})
}

func TestQueryIncompleteScanProof(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		name   string
		checks []querySourceCheck
		want   error
	}{
		{"complete", []querySourceCheck{{text: "SELECT 0,0", reportsIncomplete: true}, {text: "SELECT 1", requiresIncomplete: true}}, nil},
		{"incomplete", []querySourceCheck{{text: "SELECT 0,1", reportsIncomplete: true}, {text: "SELECT 1", requiresIncomplete: true}}, ErrQueryCoverage},
		{"integrity_first", []querySourceCheck{{text: "SELECT 1,0", reportsIncomplete: true}, {text: "SELECT 0", requiresIncomplete: true}}, ErrQueryCoverage},
		{"missing_proof", []querySourceCheck{{text: "SELECT 0", requiresIncomplete: true}}, ErrEvidence},
		{"negative_proof", []querySourceCheck{{text: "SELECT 0,-1", reportsIncomplete: true}, {text: "SELECT 0", requiresIncomplete: true}}, ErrEvidence},
		{"nonadjacent", []querySourceCheck{{text: "SELECT 0,0", reportsIncomplete: true}, {text: "SELECT 0"}, {text: "SELECT 0", requiresIncomplete: true}}, ErrEvidence},
		{"separate_sources", []querySourceCheck{{text: "SELECT 0,0", reportsIncomplete: true}, {text: "SELECT 1", requiresIncomplete: true}, {text: "SELECT 0,1", reportsIncomplete: true}, {text: "SELECT 1", requiresIncomplete: true}}, ErrQueryCoverage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := querySQL{checks: tc.checks}
			if _, err := q.checkSources(context.Background(), db); !errors.Is(err, tc.want) {
				t.Fatal(err, tc.want)
			}
		})
	}
	if _, err := db.Exec("CREATE TABLE incomplete(n INTEGER); INSERT INTO incomplete VALUES(0)"); err != nil {
		t.Fatal(err)
	}
	q := querySQL{checks: []querySourceCheck{{text: "SELECT 0,n FROM incomplete", reportsIncomplete: true}, {text: "SELECT 1", requiresIncomplete: true}}}
	if _, err := q.checkSources(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE incomplete SET n=1"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.checkSources(context.Background(), db); !errors.Is(err, ErrQueryCoverage) {
		t.Fatal("reused stale proof", err)
	}
}
