package lakerecords

import (
	"jsonstorage/internal/schemacatalog"
	"strings"
)

// Called only for a single direct string key. Operates on grouped key_matches,
// never expands joined record pairs or starts another source scan. Literal tokens
// are versioned Go constants, never caller text. Equality itself stays unchanged.
func relationshipNoiseColumns(ctes, columns []string) ([]string, []string) {
	tokens := []string{}
	for _, v := range schemacatalog.RelationshipNoiseTokens() {
		tokens = append(tokens, "'"+strings.ReplaceAll(v, "'", "''")+"'")
	}
	predicate := "lower(trim(key_0, chr(32)||chr(9)||chr(10)||chr(13)||chr(12)||chr(11))) IN (" + strings.Join(tokens, ",") + ")"
	ctes = append(ctes, "known_noise AS MATERIALIZED (SELECT count(*) keys,coalesce(sum(ln),0)::BIGINT lm,coalesce(sum(rn),0)::BIGINT rm,coalesce(sum(ln::HUGEINT*rn::HUGEINT),0)::VARCHAR pairs FROM key_matches WHERE "+predicate+")")
	for _, column := range []string{"keys", "lm", "rm", "pairs"} {
		columns = append(columns, "(SELECT "+column+" FROM known_noise)")
	}
	return ctes, columns
}
