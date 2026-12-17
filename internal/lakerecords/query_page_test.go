package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/queryspec"
)

func pageSQLFixture(docs map[string]string, blocked string) querySQL {
	q := querySQL{recordInvalid: "0"}
	values := []string{}
	ids := []string{}
	for id := range docs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		values = append(values, "("+q.param(id)+","+q.param([]byte(docs[id]))+")")
	}
	matched := "SELECT NULL::VARCHAR id,NULL::BLOB raw WHERE FALSE"
	if len(values) > 0 {
		matched = "SELECT * FROM (VALUES " + strings.Join(values, ",") + ") v(id,raw)"
	}
	q.recordCTEs = []string{"matched AS (" + matched + ")", "coverage AS (SELECT " + blocked + "::BIGINT blocked)"}
	return q
}

func TestRecordPageSQLPrefixAndOrdering(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	docs := map[string]string{"A": " {} ", "a' OR true --": `{"x":1}`, "z": `{"x":123456}`, "é": `"utf8"`, "e\u0301": `[]`}
	ids := []string{}
	for id := range docs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, limits := range []queryspec.Limits{{Rows: 1, Bytes: 1000}, {Rows: 2, Bytes: 1000}, {Rows: 4, Bytes: 16}, {Rows: 100, Bytes: 1000}} {
		remaining := append([]string(nil), ids...)
		w := queryspec.RecordPageRequest{Limits: limits}
		for len(remaining) > 0 {
			q := pageSQLFixture(docs, "0")
			if err := q.recordPageQuery(w); err != nil || strings.Contains(q.text, "OR true --") || strings.Contains(q.text, "OFFSET") {
				t.Fatal("unsafe page compilation", err)
			}
			out, err := executeRecordPage(context.Background(), db, q, QueryCut{}, w)
			if err != nil {
				t.Fatal(err)
			}
			want, size := []QueryRecord{}, 0
			for _, id := range remaining {
				if len(want) == limits.Rows || size+len(docs[id]) > limits.Bytes {
					break
				}
				want = append(want, QueryRecord{ID: id, Raw: docs[id]})
				size += len(docs[id])
			}
			if !out.PageComplete || !reflect.DeepEqual(out.Records, want) || out.Returned != len(want) || out.Bytes != size || out.HasMore != (len(want) < len(remaining)) {
				t.Fatal("page does not match independent ordered prefix", out, want)
			}
			remaining = remaining[len(want):]
			if out.HasMore {
				if out.NextAfterID != want[len(want)-1].ID {
					t.Fatal("wrong continuation boundary")
				}
				w.AfterID = out.NextAfterID
			} else if out.NextAfterID != "" {
				t.Fatal("terminal page issued continuation")
			}
		}
	}
	for _, after := range []string{"", "not-a-record"} {
		w := queryspec.RecordPageRequest{AfterID: after, Limits: queryspec.Limits{Rows: 1, Bytes: 1}}
		q := pageSQLFixture(nil, "0")
		_ = q.recordPageQuery(w)
		out, err := executeRecordPage(context.Background(), db, q, QueryCut{}, w)
		if err != nil || !out.PageComplete || out.Returned != 0 || out.HasMore || out.NextAfterID != "" {
			t.Fatal("empty page", out, err)
		}
	}
	// Never skip an oversized record to return a later smaller one, and never
	// turn incomplete source coverage into an empty page after the keyset bound.
	for _, tc := range []struct {
		blocked, after string
		want           error
	}{{"0", "", ErrQueryBudget}, {"1", "zzzz", ErrQueryCoverage}} {
		w := queryspec.RecordPageRequest{AfterID: tc.after, Limits: queryspec.Limits{Rows: 10, Bytes: 2}}
		q := pageSQLFixture(map[string]string{"a": `{"large":true}`, "b": `{}`}, tc.blocked)
		_ = q.recordPageQuery(w)
		out, err := executeRecordPage(context.Background(), db, q, QueryCut{}, w)
		if !errors.Is(err, tc.want) || out.PageComplete || len(out.Records) != 0 {
			t.Fatal("failed page leaked data", out, err)
		}
	}
}

func TestRecordPageCompilerAndCutGuards(t *testing.T) {
	cat := queryUnitCatalog()
	r := &QueryReader{protectCuts: true}
	cut := QueryCut{reader: r, tenant: "t", tables: map[string]TableSnapshot{"c": {}}, until: time.Now().Add(-time.Second), pin: "expired"}
	w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 1000}}
	for _, p := range []QueryPlan{{Collection: "c", Output: "left", Mode: "records"}, {Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "records"}} {
		q, err := compileLakeQuery(cut, cat, p, QueryLimits(w.Limits))
		if err != nil || q.recordPageQuery(w) != nil || !strings.Contains(q.text, "coverage AS") || strings.Contains(q.text, "s.n<=") {
			t.Fatal("page compiler lost source guards or retained whole-result budget", err)
		}
		if !q.recordPayloads || !strings.Contains(q.text, "page_keys AS MATERIALIZED (") || !strings.Contains(q.recordIntegrityText, "lake_raw_sha256(raw_bytes) content_hash FROM record_payloads") || !strings.Contains(q.recordIntegrityText, "m.content_hash IS DISTINCT FROM r.content_hash") {
			t.Fatal("page materializes all payloads or lost whole-selection hash coverage")
		}
		if out, err := r.ExecuteRecordPage(context.Background(), cut, cat, p, w); !errors.Is(err, ErrQueryCut) || out.PageComplete {
			t.Fatal("expired cut reached DB", out, err)
		}
		unprotected := &QueryReader{}
		if _, err := unprotected.ExecuteRecordPage(context.Background(), cut, cat, p, w); !errors.Is(err, ErrQueryCut) {
			t.Fatal("paging without retention protection")
		}
		p.Mode = "count"
		if _, err := r.ExecuteRecordPage(context.Background(), cut, cat, p, w); !errors.Is(err, ErrQueryPlan) {
			t.Fatal("paged an aggregate", err)
		}
		q, err = compileLakeQuery(cut, cat, p, QueryLimits(w.Limits))
		if err != nil || !errors.Is(q.recordPageQuery(w), ErrQueryPlan) {
			t.Fatal("aggregate exposed record window", err)
		}
	}
}

func TestRecordPageStreamsPayloadsAndChecksBeyondWindow(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.Exec("SET memory_limit='256MB'; SET max_temp_directory_size='512MB'; SET threads=2"); err != nil {
		t.Fatal(err)
	}
	for _, corrupt := range []bool{false, true} {
		// 256 MiB of matched raw payload, but a one-record page. Hash
		// corruption is deliberately in the final record, outside the page.
		hash := "sha256(raw_bytes)"
		if corrupt {
			hash = "CASE WHEN record_id='008191' THEN 'wrong' ELSE sha256(raw_bytes) END"
		}
		q := querySQL{recordInvalid: "0"}
		q.prepareRecordPages([]string{"payload_source AS NOT MATERIALIZED (SELECT lpad(i::VARCHAR,6,'0') record_id,encode(repeat(md5(i::VARCHAR),1024)) raw_bytes FROM range(8192) t(i))"},
			"SELECT record_id id,"+hash+" content_hash FROM payload_source", "payload_source", []string{"SELECT 0 blocked"})
		w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 65536}}
		if err = q.recordPageQuery(w); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) { t.Logf("page phase=%s end=%v", e.Phase, e.End) })
		out, err := executeRecordPage(ctx, db, q, QueryCut{}, w)
		cancel()
		if corrupt {
			if !errors.Is(err, ErrQueryCoverage) || out.PageComplete || len(out.Records) != 0 {
				t.Fatal("unreturned corruption hidden", out, err)
			}
			continue
		}
		if err != nil || !out.PageComplete || !out.HasMore || len(out.Records) != 1 || out.Records[0].ID != "000000" || out.Bytes != 32768 {
			t.Fatal("bounded page", out, err)
		}
	}
}

func TestRecordPageRechecksHydratedBytes(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.Exec("CREATE TABLE page_input AS SELECT 'a' record_id,encode('{}') raw_bytes,sha256(encode('{}')) content_hash"); err != nil {
		t.Fatal(err)
	}
	q := querySQL{recordInvalid: "0"}
	q.prepareRecordPages(nil, "SELECT record_id id,content_hash FROM page_input", "page_input", []string{"SELECT 0 blocked"})
	w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 100}}
	if err = q.recordPageQuery(w); err != nil {
		t.Fatal(err)
	}
	changed := false
	ctx := WithQueryPhaseObserver(context.Background(), func(e QueryPhaseEvent) {
		if e.Phase == "matching_page" && !e.End {
			if _, err := db.Exec("UPDATE page_input SET raw_bytes=encode('{\"tampered\":true}')"); err != nil {
				t.Fatal(err)
			}
			changed = true
		}
	})
	out, err := executeRecordPage(ctx, db, q, QueryCut{}, w)
	if !changed || !errors.Is(err, ErrQueryCoverage) || out.PageComplete || len(out.Records) != 0 {
		t.Fatal("hydrated corruption escaped", out, err)
	}
}

func TestRecordPageIntegrityChecksFullSelection(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(`CREATE TABLE page_payloads(record_id VARCHAR,raw_bytes BLOB);
INSERT INTO page_payloads VALUES ('a',encode('{}')),('b',encode('{}')),('unrelated',encode('not JSON'))`); err != nil {
		t.Fatal(err)
	}
	makeQuery := func() querySQL {
		q := querySQL{recordInvalid: "0"}
		q.prepareRecordPages(nil, `SELECT id,sha256(encode('{}')) content_hash FROM (VALUES ('a'),('b')) v(id)`, "page_payloads", []string{"SELECT 0 blocked"})
		if err := q.recordPageQuery(queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 100}}); err != nil {
			t.Fatal(err)
		}
		return q
	}
	q := makeQuery()
	if err := ensureQueryRawDigest(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	// Hash compactly before any join, then validate only matching IDs. Extra
	// source hashes are intentional; a page bound must never limit integrity.
	proof := strings.Index(q.recordIntegrityText, " SELECT count(*) FROM record_hashes r RIGHT JOIN")
	if proof < 0 {
		t.Fatal("proof join missing")
	}
	var hashed int
	if err = db.QueryRow(q.recordIntegrityText[:proof] + " SELECT count(*) FROM record_hashes").Scan(&hashed); err != nil || hashed != 3 {
		t.Fatal("incorrect hash population", hashed, err)
	}
	w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 100}}
	if out, err := executeRecordPage(context.Background(), db, q, QueryCut{}, w); err != nil || len(out.Records) != 1 || out.Records[0].ID != "a" || !out.HasMore {
		t.Fatal("exact selection", out, err)
	}
	for _, mutation := range []string{`UPDATE page_payloads SET raw_bytes=encode('tampered') WHERE record_id='b'`, `UPDATE page_payloads SET raw_bytes=NULL WHERE record_id='b'`, `DELETE FROM page_payloads WHERE record_id='b'`} {
		if _, err = db.Exec(mutation); err != nil {
			t.Fatal(err)
		}
		out, err := executeRecordPage(context.Background(), db, makeQuery(), QueryCut{}, w)
		if !errors.Is(err, ErrQueryCoverage) || out.PageComplete || len(out.Records) != 0 {
			t.Fatal("off-page corruption/missing payload escaped", out, err)
		}
	}
}
