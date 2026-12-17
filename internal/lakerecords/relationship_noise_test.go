package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

func TestRelationshipPopulationNoiseSQL(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, array := range []bool{false, true} {
		ctes := []string{
			"left_base AS (SELECT range id FROM range(100257))",
			"right_base AS (SELECT range id FROM range(80257))",
			"left_keyed AS (SELECT range id,CASE WHEN range<100000 THEN ' UNKNOWN ' ELSE 'id:'||range::VARCHAR END key_0 FROM range(100257))",
			"right_keyed AS (SELECT range id,CASE WHEN range<80000 THEN ' UNKNOWN ' ELSE 'id:'||(range+20000)::VARCHAR END key_0 FROM range(80257))",
		}
		q := querySQL{validationNoise: true, validationArray: array}
		if array {
			// Repeated elements do not increase parent/key membership counts.
			ctes[2] = "left_keyed AS (SELECT p.range id,' UNKNOWN ' key_0 FROM range(100000) p CROSS JOIN range(3) dup UNION ALL SELECT range,'id:'||range::VARCHAR FROM range(100000,100257))"
			q.validationText = arrayRelationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1, true)
		} else {
			q.validationText = relationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1, true)
		}
		got, e := executeRelationshipEvidence(ctx, db, q)
		want := &schemacatalog.RelationshipNoiseCounts{Version: schemacatalog.RelationshipNoiseVersion, DistinctKeys: 1, LeftMemberships: 100000, RightMemberships: 80000, JoinPairs: "8000000000"}
		if e != nil || !reflect.DeepEqual(got.KnownNoise, want) || got.MatchedDistinctKeys != 258 || got.JoinPairs != "8000000257" {
			t.Fatal(array, got, e)
		}
	}
	// Check Go/SQL normalization parity without changing case-sensitive key
	// equality, plus empty/no-match populations and all known negative tokens.
	values := append(schemacatalog.RelationshipNoiseTokens(), "\tUnKnOwN\n", "ActiveX", "east", "\u00a0unknown\u00a0")
	for _, value := range values {
		literal := "'" + strings.ReplaceAll(value, "'", "''") + "'"
		ctes := []string{"left_keyed AS (SELECT " + literal + " key_0)", "right_keyed AS (SELECT " + literal + " key_0)"}
		got, e := executeRelationshipEvidence(ctx, db, querySQL{validationNoise: true, validationText: relationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1, true)})
		want := int64(0)
		if schemacatalog.KnownRelationshipNoise(value) {
			want = 1
		}
		if e != nil || got.KnownNoise == nil || got.KnownNoise.DistinctKeys != want {
			t.Fatal(fmt.Sprintf("%q", value), got, e)
		}
	}
	for _, right := range []string{"SELECT 'different' key_0", "SELECT NULL::VARCHAR key_0 WHERE FALSE"} {
		ctes := []string{"left_keyed AS (SELECT 'unknown' key_0)", "right_keyed AS (" + right + ")"}
		got, e := executeRelationshipEvidence(ctx, db, querySQL{validationNoise: true, validationText: relationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1, true)})
		if e != nil || got.KnownNoise == nil || got.KnownNoise.DistinctKeys != 0 || got.KnownNoise.JoinPairs != "0" {
			t.Fatal(got, e)
		}
	}
	t.Log("scalar/array exact population noise: eight-billion noisy pairs, 257 clean keys, array deduplication and Go/SQL lexicon parity")
}
