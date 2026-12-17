package lakerecords

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// A bounded scheduling choice, never a data/result cap. This is the physical
// population across all input shards, not a sample or the raw-record count
// (one record can produce many postings). Unknown, large or rebound summaries
// require an exact bounded selected-source probe. Both builders read the entire selected source with the
// same memory/spill caps and exact distinct/order verification.
const smallMembershipSourceRows int64 = 65536

func smallMembershipSources(inputs []MembershipProjectionInputCut) bool {
	if len(inputs) == 0 {
		return false
	}
	var total int64
	for _, input := range inputs {
		s := input.Snapshot
		if s.SnapshotID <= 0 || s.recordCountSnapshot != s.SnapshotID || s.recordCountUpperBound < 0 || s.recordCountUpperBound > smallMembershipSourceRows-total {
			return false
		}
		total += s.recordCountUpperBound
	}
	return true
}

// Small generations should not bind and scan the same remote source sixteen
// times. One engine performs one reduction. Large generations retain independent
// range checkpoints; bounded small builds retry as a whole until the existing
// atomic plan manifest is published. Completed plans from either layout are
// still reused by the worker before choosing a builder.
func buildMembershipProjectionSmall(ctx context.Context, open OpenDB, sourceSQL string, sourceArgs []any,
	destination string, options MembershipProjectionBuildOptions) ([]MembershipProjectionArtifact, error) {
	if err := os.MkdirAll(options.TempDir, 0o700); err != nil {
		return nil, err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".membership-small-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(private)
	spill, err := os.MkdirTemp(options.TempDir, ".membership-small-spill-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(spill)
	options.TempDir, options.Threads = spill, 1
	db, err := open(ctx)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return nil, err
	}
	path := filepath.Join(private, "membership.parquet")
	statement := `COPY (
SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
FROM (` + sourceSQL + `) membership_source
GROUP BY tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
ORDER BY value_digest,value_type,collection,field_id,tenant,namespace,digest_key_id
) TO '` + membershipSQLString(path) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, options.RowGroupRows)
	if _, err = db.ExecContext(ctx, statement, sourceArgs...); err != nil {
		return nil, withBackgroundStage("membership_small_reduce", err)
	}
	artifact, err := inspectMembershipProjection(ctx, db, path, options.RowGroupRows)
	if err != nil {
		return nil, err
	}
	return finalizeMembershipProjectionOutput(ctx, private, destination, []MembershipProjectionArtifact{artifact}, options.RowGroupRows)
}

// Materialize at most threshold+1 selected posting rows. Fewer proves source
// exhaustion, not a statistical sample. An overflow is discarded and cannot be
// published as complete; the existing resumable range builder reads the source.
// The connection closes before reduction, so this adds no concurrent engine.
func spoolSmallMembershipSource(ctx context.Context, open OpenDB, sourceSQL string, args []any, path string,
	options MembershipProjectionBuildOptions) (bool, error) {
	if err := os.MkdirAll(options.TempDir, 0700); err != nil {
		return false, err
	}
	spill, err := os.MkdirTemp(options.TempDir, ".membership-probe-spill-")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(spill)
	options.TempDir, options.Threads = spill, 1
	db, err := open(ctx)
	if err != nil {
		return false, err
	}
	defer db.Close()
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return false, err
	}
	statement := `COPY (SELECT * FROM (` + sourceSQL + `) selected_memberships LIMIT ` + fmt.Sprint(smallMembershipSourceRows+1) + `) TO '` + membershipSQLString(path) + `' (FORMAT PARQUET,COMPRESSION ZSTD)`
	if _, err = db.ExecContext(ctx, statement, args...); err != nil {
		return false, withBackgroundStage("membership_source_probe", err)
	}
	var rows int64
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", path).Scan(&rows); err != nil {
		return false, err
	}
	if rows < 0 || rows > smallMembershipSourceRows+1 {
		return false, ErrEvidence
	}
	return rows <= smallMembershipSourceRows, nil
}
