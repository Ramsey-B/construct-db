package lakerecords

import (
	"fmt"
	"strings"
)

// Count deduplicated parent/key memberships, then join grouped keys. Never
// enumerate the potentially quadratic opposite-side parent pairs. Parent
// presence and matched-parent counts are separate from membership coverage.
func arrayRelationshipEvidenceSQL(ctes, coverage []string, invalid string, pairs int, noise ...bool) string {
	var keys, present, on, selected, match []string
	for i := 0; i < pairs; i++ {
		k := fmt.Sprintf("key_%d", i)
		keys = append(keys, k)
		present = append(present, k+" IS NOT NULL")
		on = append(on, "l."+k+"=r."+k)
		selected = append(selected, "l."+k+" "+k)
		match = append(match, "p."+k+"=m."+k)
	}
	ctes = append(ctes, "coverage AS (SELECT sum(blocked) blocked FROM ("+strings.Join(coverage, " UNION ALL ")+") c)")
	var columns []string
	for _, side := range []string{"left", "right"} {
		p, g := side+"_present", side+"_key_counts"
		ctes = append(ctes, p+" AS MATERIALIZED (SELECT DISTINCT id,"+strings.Join(keys, ",")+" FROM "+side+"_keyed WHERE "+strings.Join(present, " AND ")+")")
		ctes = append(ctes, g+" AS MATERIALIZED (SELECT "+strings.Join(keys, ",")+",count(*) n FROM "+p+" GROUP BY "+strings.Join(keys, ",")+")")
		columns = append(columns, "(SELECT count(*) FROM "+side+"_base)", "(SELECT count(DISTINCT id) FROM "+p+")", "(SELECT count(*) FROM "+g+")", "(SELECT count(*) FROM "+g+" WHERE n>1)", "(SELECT coalesce(max(n),0) FROM "+g+")")
	}
	ctes = append(ctes, "key_matches AS MATERIALIZED (SELECT "+strings.Join(selected, ",")+",l.n ln,r.n rn FROM left_key_counts l JOIN right_key_counts r ON "+strings.Join(on, " AND ")+")")
	columns = append(columns, "(SELECT count(*) FROM key_matches)")
	for _, side := range []string{"left", "right"} {
		columns = append(columns, "(SELECT count(DISTINCT p.id) FROM "+side+"_present p WHERE EXISTS(SELECT 1 FROM key_matches m WHERE "+strings.Join(match, " AND ")+"))")
	}
	columns = append(columns, "(SELECT coalesce(sum(ln::HUGEINT*rn::HUGEINT),0)::VARCHAR FROM key_matches)", "(SELECT coalesce(max(rn),0) FROM key_matches)", "(SELECT coalesce(max(ln),0) FROM key_matches)", "(SELECT count(*) FROM left_present)", "(SELECT coalesce(sum(ln),0)::BIGINT FROM key_matches)", "(SELECT count(*) FROM right_present)", "(SELECT coalesce(sum(rn),0)::BIGINT FROM key_matches)")
	columns = append(columns, "(SELECT coalesce(max(ln::HUGEINT*rn::HUGEINT),0)::VARCHAR FROM key_matches)")
	if len(noise) > 0 && noise[0] {
		ctes, columns = relationshipNoiseColumns(ctes, columns)
	}
	return "WITH " + strings.Join(ctes, ",\n") + " SELECT (SELECT blocked FROM coverage)," + invalid + "," + strings.Join(columns, ",")
}
