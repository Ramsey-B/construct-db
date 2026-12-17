package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func TestColumnarFieldMutationsReplayDeleteAndRollback(t *testing.T) {
	ctx := context.Background()
	scope := fieldvalue.Scope{Tenant: "tenant", Namespace: "fv", Collection: "arbitrary"}
	source := fieldvalue.SourceCut{TableUUID: "raw-table", Snapshot: "1"}
	extractor := fieldvalue.Extractor{DigestKeyID: "key", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	makeBatch := func(collection string, revision int64, count int) fieldvalue.WriteBatch {
		s := scope
		s.Collection = collection
		batch := fieldvalue.WriteBatch{Scope: s, Source: source}
		for i := 0; i < count; i++ {
			raw := []byte(fmt.Sprintf(`{"links":[{"key":"same"},{"key":"same"}],"flag":true,"missing":null,"identifier":"i-%d","value":%d}`, i, i+1000))
			record := fieldvalue.Record{Scope: s, ID: fmt.Sprintf("record-%d", i), Revision: revision, ContentProof: hashString(string(raw)), Source: source, JSON: raw}
			occurrences, err := extractor.ExtractDynamic(record)
			if err != nil {
				t.Fatal(err)
			}
			batch.Records = append(batch.Records, fieldvalue.RecordMutation{RecordID: record.ID, Revision: revision, ContentProof: record.ContentProof, Occurrences: occurrences})
		}
		return batch
	}
	initial := makeBatch(scope.Collection, 1, 96) // spans multiple encoding groups
	occurrences, postings, err := stageFieldValueMutation(ctx, t.TempDir(), initial)
	if err != nil {
		t.Fatal(err)
	}
	database := filepath.Join(t.TempDir(), "mutations.duckdb")
	open := func(context.Context) (*sql.DB, error) { return sql.Open("duckdb", database) }
	db, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(query, err)
		}
	}
	var catalog string
	if err = db.QueryRow("SELECT current_database()").Scan(&catalog); err != nil {
		t.Fatal(err)
	}
	exec("CREATE SCHEMA fv")
	exec("CREATE TABLE fv.occurrences AS SELECT * FROM read_parquet(?) WHERE false", occurrences)
	exec("CREATE TABLE fv.occurrences_p AS SELECT * FROM read_parquet(?) WHERE false", postings)
	lake, err := NewFieldValueLake(open, catalog, "fv", "occurrences", 16)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ { // duplicate delivery, including an unknown commit reply
		if err = lake.Apply(ctx, initial); err != nil {
			t.Fatal(err)
		}
	}
	for _, check := range []struct{ table, path string }{{"occurrences", occurrences}, {"occurrences_p", postings}} {
		var difference int
		if err = db.QueryRow(`SELECT count(*) FROM (
 (SELECT * FROM fv.`+check.table+` EXCEPT ALL SELECT * FROM read_parquet(?))
 UNION ALL (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM fv.`+check.table+`))`, check.path, check.path).Scan(&difference); err != nil || difference != 0 {
			t.Fatal("replayed multiset differs", check.table, difference, err)
		}
	}
	// Independent checks for null canonical values, duplicate array positions,
	// posting aggregation and noise exclusion; equality alone could share a bug.
	var records, revisions, canonical, arrayRows, postingTwos, postingNoise int
	if err = db.QueryRow(`SELECT count(DISTINCT record_id),max(record_revision),count(canonical_value),count(*) FILTER(WHERE lineage_depth=1) FROM fv.occurrences`).Scan(&records, &revisions, &canonical, &arrayRows); err != nil || records != 96 || revisions != 1 || canonical != 0 || arrayRows != 192 {
		t.Fatal(records, revisions, canonical, arrayRows, err)
	}
	if err = db.QueryRow(`SELECT count(*) FILTER(WHERE occurrence_count=2),count(*) FILTER(WHERE value_type NOT IN ('string','integer')) FROM fv.occurrences_p`).Scan(&postingTwos, &postingNoise); err != nil || postingTwos != 96 || postingNoise != 0 {
		t.Fatal(postingTwos, postingNoise, err)
	}
	// The second INSERT fails after the first table has been replaced. Both
	// original tables must survive, then the exact same page must succeed.
	exec("ALTER TABLE fv.occurrences_p RENAME TO saved_postings")
	exec("CREATE TABLE fv.occurrences_p AS SELECT * REPLACE(CAST(value_type AS BIGINT) AS value_type) FROM fv.saved_postings WHERE false")
	updated := makeBatch(scope.Collection, 2, 96)
	if err = lake.Apply(ctx, updated); err == nil {
		t.Fatal("forced posting conversion failure succeeded")
	}
	if err = db.QueryRow("SELECT max(record_revision) FROM fv.occurrences").Scan(&revisions); err != nil || revisions != 1 {
		t.Fatal("partial transaction escaped", revisions, err)
	}
	exec("DROP TABLE fv.occurrences_p")
	exec("ALTER TABLE fv.saved_postings RENAME TO occurrences_p")
	if err = lake.Apply(ctx, updated); err != nil {
		t.Fatal(err)
	}
	if err = lake.Apply(ctx, makeBatch("other", 1, 1)); err != nil {
		t.Fatal(err)
	}
	// Delete one record and replace another with a valid empty object. Neither
	// produces a staged row, but both must remove previous occurrences/postings.
	removed := fieldvalue.WriteBatch{Scope: scope, Source: source, Records: []fieldvalue.RecordMutation{
		{RecordID: "record-0", Revision: 3, ContentProof: "delete", Deleted: true},
		{RecordID: "record-1", Revision: 3, ContentProof: hashString("{}")},
	}}
	for i := 0; i < 2; i++ {
		if err = lake.Apply(ctx, removed); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"occurrences", "occurrences_p"} {
		if err = db.QueryRow("SELECT count(DISTINCT record_id) FROM fv."+table+" WHERE collection=?", scope.Collection).Scan(&records); err != nil || records != 94 {
			t.Fatal("empty replacement/delete failed", table, records, err)
		}
	}
	if err = lake.ApplyRebuildStart(ctx, makeBatch(scope.Collection, 4, 1)); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"occurrences", "occurrences_p"} {
		if err = db.QueryRow("SELECT count(DISTINCT collection||record_id) FROM fv." + table).Scan(&records); err != nil || records != 2 {
			t.Fatal("scope reset affected unrelated collection", table, records, err)
		}
	}
}
