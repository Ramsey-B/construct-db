package lakerecords

import (
	"context"
	"database/sql"
)

const countSummaryMembershipKeys = "tenant,namespace,collection,field_id,value_type,digest_key_id,record_id,value_digest"

// A map task must retain (parent,value), not just a local DISTINCT count. The
// same parent/value can span input files and nested-array batches. SUM combines
// occurrences; one merged row represents one membership. Noise extrema must
// survive every merge level so an inconsistent classification cannot disappear.
func countSummaryMembershipSQL(source string, partial bool) string {
	counts, low, high := "occurrence_count", "known_noise", "known_noise"
	if partial {
		counts, low, high = "occurrences", "min_noise", "max_noise"
	}
	return `SELECT ` + countSummaryMembershipKeys + `,
sum(` + counts + `)::BIGINT occurrences,min(` + low + `) min_noise,max(` + high + `) max_noise
FROM (` + source + `) summary_membership_input GROUP BY ` + countSummaryMembershipKeys
}

func createCountSummaryMembers(ctx context.Context, db *sql.DB, source string, args []any, partial bool) error {
	if db == nil || source == "" {
		return ErrEvidence
	}
	_, err := db.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE count_summary_members AS `+
		countSummaryMembershipSQL(source, partial), args...)
	return withBackgroundStage("count_summary_parent_reduce", err)
}
