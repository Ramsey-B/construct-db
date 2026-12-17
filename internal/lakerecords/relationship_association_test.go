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

// Diagnostic cases, not held-out calibration. Labels describe the authored
// fixture's meaning independently of the numeric evidence. The paired positive
// and negative examples intentionally have indistinguishable statistics.
func TestRelationshipAssociationEvidenceOracle(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, tc := range []struct {
		name, label string
		left, right [][]string
	}{
		{"owner_reference", "related", [][]string{{"person:a"}, {"person:a"}}, [][]string{{"person:a"}}},
		{"reused_namespace", "unrelated", [][]string{{"person:a"}, {"person:a"}}, [][]string{{"person:a"}}},
		{"regional_services", "related", [][]string{{"west"}, {"west"}, {"east"}, {"east"}}, [][]string{{"west"}, {"west"}, {"west"}, {"east"}, {"east"}, {"east"}}},
		{"mixed_direction_multiplicity", "related", [][]string{{"west"}, {"west"}, {"east"}}, [][]string{{"west"}, {"east"}, {"east"}}},
		{"unrelated_statuses", "unrelated", [][]string{{"active"}, {"active"}, {"inactive"}, {"inactive"}}, [][]string{{"active"}, {"active"}, {"active"}, {"inactive"}, {"inactive"}, {"inactive"}}},
		{"partial_email_reference", "related", [][]string{{"a@example.test"}, {"b@example.test"}, {"missing@example.test"}}, [][]string{{"a@example.test"}, {"b@example.test"}, {"c@example.test"}}},
		{"array_capabilities", "related", [][]string{{"application/pdf", "image/png", "image/png"}, {"application/pdf"}, {}}, [][]string{{"application/pdf", "image/png"}, {"image/png"}}},
		{"partial_array_memberships", "related", [][]string{{"application/pdf", "image/png"}, {"application/pdf", "video/mp4"}}, [][]string{{"application/pdf"}, {"application/pdf"}}},
		{"common_placeholder", "unrelated", [][]string{{"unknown"}, {"unknown"}, {"unknown"}, {"a"}}, [][]string{{"unknown"}, {"unknown"}, {"unknown"}, {"b"}}},
		{"disjoint_domains", "unrelated", [][]string{{"west"}, {"east"}}, [][]string{{"north"}, {"south"}}},
		{"empty_population", "unknown", [][]string{{}, {}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ctes []string
			for i, rows := range [][][]string{tc.left, tc.right} {
				side := []string{"left", "right"}[i]
				ctes = append(ctes, fmt.Sprintf("%s_base AS (SELECT range id FROM range(%d))", side, len(rows)))
				var values []string
				for parent, keys := range rows {
					for _, key := range keys {
						values = append(values, fmt.Sprintf("(%d,'%s')", parent, strings.ReplaceAll(key, "'", "''")))
					}
				}
				query := "SELECT NULL::BIGINT id,NULL::VARCHAR key_0 WHERE FALSE"
				if len(values) > 0 {
					query = "SELECT * FROM (VALUES " + strings.Join(values, ",") + ") v(id,key_0)"
				}
				ctes = append(ctes, side+"_keyed AS ("+query+")")
			}
			q := querySQL{validationArray: true, validationText: arrayRelationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1)}
			got, err := executeRelationshipEvidence(ctx, db, q)
			want := associationOracle(tc.left, tc.right)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatal("grouped SQL disagrees with parent-set oracle", got, want, err)
			}
			m, err := schemacatalog.MeasureExactRelationship(got, "left", "right")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("semantic_label=%s matched_keys=%d pairs=%s largest_key_pairs=%s multiplicity=%s", tc.label, got.MatchedDistinctKeys, got.JoinPairs, got.MaxKeyJoinPairs, m.MatchedKeyMultiplicity)
		})
	}
}

// Independent parent-set oracle: no SQL, profiler signatures, score or field
// names. Each key retains the set of parents containing it, not occurrence count.
func associationOracle(left, right [][]string) schemacatalog.ExactRelationshipEvidence {
	population := func(rows [][]string) (map[string]map[int]bool, schemacatalog.ExactKeyPopulation) {
		keys := map[string]map[int]bool{}
		p := schemacatalog.ExactKeyPopulation{Records: int64(len(rows))}
		for parent, values := range rows {
			if len(values) > 0 {
				p.KeyedRecords++
			}
			for _, v := range values {
				if keys[v] == nil {
					keys[v] = map[int]bool{}
				}
				keys[v][parent] = true
			}
		}
		p.DistinctKeys = int64(len(keys))
		for _, parents := range keys {
			n := int64(len(parents))
			p.KeyMemberships += n
			if n > 1 {
				p.DuplicateKeys++
			}
			if n > p.MaxMultiplicity {
				p.MaxMultiplicity = n
			}
		}
		return keys, p
	}
	l, lp := population(left)
	r, rp := population(right)
	e := schemacatalog.ExactRelationshipEvidence{Algorithm: "exact_parent_key_memberships_v1", Left: lp, Right: rp}
	lm, rm := map[int]bool{}, map[int]bool{}
	var pairs, largest int64
	for key, parents := range l {
		other := r[key]
		if len(other) == 0 {
			continue
		}
		e.MatchedDistinctKeys++
		n, m := int64(len(parents)), int64(len(other))
		e.Left.MatchedKeyMemberships += n
		e.Right.MatchedKeyMemberships += m
		for p := range parents {
			lm[p] = true
		}
		for p := range other {
			rm[p] = true
		}
		pairs += n * m
		if n*m > largest {
			largest = n * m
		}
		if m > e.MaxMatchesPerLeft {
			e.MaxMatchesPerLeft = m
		}
		if n > e.MaxMatchesPerRight {
			e.MaxMatchesPerRight = n
		}
	}
	e.Left.MatchedRecords = int64(len(lm))
	e.Right.MatchedRecords = int64(len(rm))
	e.JoinPairs = fmt.Sprint(pairs)
	e.MaxKeyJoinPairs = fmt.Sprint(largest)
	return e
}
