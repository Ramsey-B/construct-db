package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/records"
)

// Run after TestLargeCollectionMutation has stopped the isolated publishers.
// Independently derive the histogram from every live JSON document. Queue
// drain alone cannot detect a stale or partially populated projection.
func TestLargeMutationIntegerIndex(t *testing.T) {
	ns := os.Getenv("LARGE_MUTATION_AUDIT_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || ns == "" {
		t.Skip("retained large mutation fixture required")
	}
	if !regexp.MustCompile(`^large_mutation_[0-9]+$`).MatchString(ns) {
		t.Fatal("requires isolated mutation warehouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	control := queueControl(t)
	const collection = "assets"
	field := jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: ns, CollectionID: collection}, `$["cost"]`)
	var secret []byte
	var key string
	type target struct {
		name     string
		snapshot int64
	}
	var occurrences, postings, values, fields, members target
	must(control.QueryRowContext(ctx, `SELECT p.secret,f.digest_key_id,
	f.derived_table_name,f.derived_snapshot,f.posting_table_name,f.posting_snapshot,
	c.values_table_name,c.values_snapshot,c.fields_table_name,c.fields_snapshot,
	m.table_name,m.snapshot_id
	FROM lake_admission.collections a JOIN lake_admission.field_value_work f USING(namespace,scope)
	JOIN lake_admission.policy p USING(namespace)
	JOIN lake_admission.count_summary_projections c ON c.namespace=a.namespace AND c.tenant=a.tenant
	JOIN lake_admission.membership_projections m ON m.namespace=a.namespace AND m.tenant=a.tenant
	WHERE a.namespace=$1 AND a.tenant=$1 AND a.collection=$2 AND f.requested=f.completed
	AND f.coverage_status='complete' AND f.indexed_records=3145728 AND f.expected_records=f.indexed_records
	AND c.sources->0->'coverage'->'source'->>'snapshot'=f.source_snapshot
	AND m.sources->0->'coverage'->'source'->>'snapshot'=f.source_snapshot`, ns, collection).Scan(
		&secret, &key, &occurrences.name, &occurrences.snapshot, &postings.name, &postings.snapshot,
		&values.name, &values.snapshot, &fields.name, &fields.snapshot, &members.name, &members.snapshot))
	extractor := fieldvalue.Extractor{DigestKeyID: key, DigestKey: secret}
	db, err := recordOpener(ns)(ctx)
	must(err)
	defer db.Close()
	wire, err := json.Marshal([]string{ns, collection})
	must(err)
	hash := sha256.Sum256(wire)
	raw, err := lakeQueryLoader(t, ns)(ctx, fmt.Sprintf("c_%x", hash[:28]))
	must(err)
	rows, err := db.QueryContext(ctx, `SELECT json_extract_string(decode(raw_bytes),'$.cost'),count(*),
	bit_xor(hash(record_id,revision))
	FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND NOT deleted GROUP BY 1`, raw.MetadataLocation, raw.SnapshotID, ns, collection)
	must(err)
	defer rows.Close()
	want := map[string]int64{}
	// Compare parent fingerprints as well as exact multiplicities. Swapping
	// two values between records would preserve the histogram.
	parentHashes := map[string]uint64{}
	var total, duplicates, largest int64
	for rows.Next() {
		var value string
		var n int64
		var parents uint64
		must(rows.Scan(&value, &n, &parents))
		canonical, e := records.CanonicalJSON([]byte(value))
		must(e)
		digest, e := extractor.EqualityDigest(ns, fieldvalue.TypeInteger, string(canonical))
		must(e)
		want[digest] += n
		parentHashes[digest] ^= parents
		total += n
		if n > 1 {
			duplicates++
		}
		largest = max(largest, n)
	}
	must(rows.Err())
	must(rows.Close())
	if total != 3145728 || len(want) != 14 {
		t.Fatalf("unexpected final raw population %d distinct %d", total, len(want))
	}
	load := lakeNamespaceLoader(t, ns, "fieldvalue")
	const predicate = " WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type='integer' AND digest_key_id=?"
	for _, check := range []struct {
		label          string
		table          target
		columns, group string
	}{
		{"occurrences", occurrences, "sum(occurrence_count),count(*),bit_xor(hash(record_id,record_revision))", " GROUP BY 1"},
		{"postings", postings, "sum(occurrence_count),count(*),bit_xor(hash(record_id,record_revision))", " GROUP BY 1"},
		{"counts", values, "occurrences,memberships,0", ""},
		{"membership", members, "1,1,0", ""},
	} {
		snap, e := load(ctx, check.table.name)
		must(e)
		rows, e := db.QueryContext(ctx, "SELECT value_digest,"+check.columns+" FROM iceberg_scan(?,snapshot_from_id:=?)"+predicate+check.group,
			snap.MetadataLocation, check.table.snapshot, ns, ns, collection, field, key)
		must(e)
		got := map[string]int64{}
		for rows.Next() {
			var digest string
			var n, parents int64
			var fingerprint uint64
			must(rows.Scan(&digest, &n, &parents, &fingerprint))
			if check.group != "" && fingerprint != parentHashes[digest] {
				t.Fatal(check.label, "parent or revision mismatch")
			}
			if got[digest] != 0 || n != parents || n < 1 {
				t.Fatal(check.label, "duplicate or invalid count")
			}
			if check.label == "membership" {
				n = want[digest]
				if n == 0 {
					t.Fatal("unexpected member")
				}
			}
			got[digest] = n
		}
		must(rows.Err())
		must(rows.Close())
		if !maps.Equal(want, got) {
			t.Fatal(check.label, "histogram mismatch")
		}
		t.Logf("%s exact distinct=%d", check.label, len(got))
	}
	snap, err := load(ctx, fields.name)
	must(err)
	var matches, all int
	must(db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE keyed_records=? AND occurrences=? AND memberships=?
	AND distinct_values=? AND duplicate_values=? AND max_multiplicity=? AND max_values_per_record=1),count(*)
	FROM iceberg_scan(?,snapshot_from_id:=?)`+predicate, total, total, total, len(want), duplicates, largest,
		snap.MetadataLocation, fields.snapshot, ns, ns, collection, field, key).Scan(&matches, &all))
	if matches != 1 || all != 1 {
		t.Fatal("incorrect field summary")
	}
	t.Logf("integer field exact rows=%d distinct=%d duplicate_values=%d max_multiplicity=%d", total, len(want), duplicates, largest)
}
