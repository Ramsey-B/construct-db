package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// These are private intermediates for one protected occurrence cut. Only
// the complete values/fields plan can be registered as query authority.
type countSummaryRecordParts struct {
	InputProof string `json:"input_proof"`
	Partitions int    `json:"partitions"`
	Files      int    `json:"files"`
	ValueProof string `json:"value_proof"`
	FieldProof string `json:"field_proof"`
	dir        string
}

func (p countSummaryRecordParts) values() string {
	return filepath.Join(p.dir, "value-parts", "*.parquet")
}

func (p countSummaryRecordParts) fields() string {
	return filepath.Join(p.dir, "field-parts", "*.parquet")
}

func (p countSummaryRecordParts) fileProofs() (string, string, int, error) {
	values, valueFiles, err := membershipProjectionInputProof(p.values())
	if err != nil {
		return "", "", 0, err
	}
	fields, fieldFiles, err := membershipProjectionInputProof(p.fields())
	if err != nil || valueFiles != fieldFiles || valueFiles > p.Partitions {
		return "", "", 0, errors.Join(err, ErrEvidence)
	}
	return values, fields, valueFiles, nil
}

func loadCountSummaryRecordParts(dir, proof string, empty bool) (countSummaryRecordParts, error) {
	var parts countSummaryRecordParts
	wire, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return parts, err
	}
	if err = json.Unmarshal(wire, &parts); err != nil {
		return parts, err
	}
	parts.dir = dir
	if parts.InputProof != proof || (parts.Partitions == 0) != empty {
		return parts, ErrEvidence
	}
	if empty {
		if parts.Files != 0 || parts.ValueProof != "" || parts.FieldProof != "" {
			return parts, ErrEvidence
		}
		return parts, nil
	}
	if parts.Partitions < 1 || parts.Partitions > 4096 || parts.Partitions&(parts.Partitions-1) != 0 {
		return parts, ErrEvidence
	}
	values, fields, files, err := parts.fileProofs()
	if err != nil || values != parts.ValueProof || fields != parts.FieldProof || files != parts.Files {
		return parts, errors.Join(err, ErrEvidence)
	}
	return parts, nil
}

func prepareCountSummaryRecordParts(ctx context.Context, open OpenDB, unit countSummaryBuildUnit,
	options MembershipProjectionBuildOptions, destination, proof string) (countSummaryRecordParts, error) {
	empty := unit.Source.Coverage.ExpectedRecords == 0
	if _, err := os.Stat(destination); err == nil {
		var parts countSummaryRecordParts
		err = timeCountSummaryPhase(ctx, "count_summary_record_resume", func() (err error) {
			parts, err = loadCountSummaryRecordParts(destination, proof, empty)
			return err
		})
		return parts, err
	} else if !os.IsNotExist(err) {
		return countSummaryRecordParts{}, err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".count-summary-records-")
	if err != nil {
		return countSummaryRecordParts{}, err
	}
	defer os.RemoveAll(private)
	ranges, partitions, err := routeProtectedCountSummaryRecords(ctx, open, unit, options, private)
	if err != nil {
		return countSummaryRecordParts{}, err
	}
	parts := countSummaryRecordParts{dir: private}
	if partitions > 0 {
		if err = timeCountSummaryPhase(ctx, "count_summary_record_reduce", func() (err error) {
			parts, err = reduceLocalCountSummaryRecordRanges(ctx, options, private, ranges, partitions)
			return err
		}); err != nil {
			return countSummaryRecordParts{}, err
		}
		parts.ValueProof, parts.FieldProof, parts.Files, err = parts.fileProofs()
		if err != nil {
			return countSummaryRecordParts{}, err
		}
	}
	parts.InputProof = proof
	wire, err := json.Marshal(parts)
	if err != nil {
		return countSummaryRecordParts{}, err
	}
	if err = os.WriteFile(filepath.Join(private, "manifest.json"), wire, 0o600); err != nil {
		return countSummaryRecordParts{}, err
	}
	if err = os.Rename(private, destination); err != nil {
		if _, statErr := os.Stat(destination); statErr == nil {
			return loadCountSummaryRecordParts(destination, proof, empty)
		}
		return countSummaryRecordParts{}, err
	}
	parts.dir = destination
	return parts, nil
}

// Close the source engine before the local reducer allocates its hash tables.
func routeProtectedCountSummaryRecords(ctx context.Context, open OpenDB, unit countSummaryBuildUnit,
	options MembershipProjectionBuildOptions, private string) (ranges []string, partitions int, err error) {
	db, err := open(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return nil, 0, err
	}
	if _, err = db.ExecContext(ctx, "SET enable_external_file_cache=false"); err != nil {
		return nil, 0, err
	}
	return routeCountSummaryRecords(ctx, db, unit, private, options.RowGroupRows)
}

func reduceLocalCountSummaryRecordRanges(ctx context.Context, options MembershipProjectionBuildOptions,
	private string, ranges []string, partitions int) (parts countSummaryRecordParts, err error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return parts, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	db.SetMaxOpenConns(1)
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return parts, err
	}
	return reduceCountSummaryRecordRanges(ctx, db, private, ranges, partitions, options.RowGroupRows)
}

const countSummaryInvalidOccurrence = "invalid count summary occurrence evidence"

// Validate the protected collection's scope, provenance and row evidence in the
// first private COPY. The writer must consume the validated occurrence count for
// every row. COPY supplies the exact row count for later local radix splits.
func routeCountSummaryRecords(ctx context.Context, db *sql.DB, unit countSummaryBuildUnit,
	private string, rowGroupRows int) ([]string, int, error) {
	if !unit.Source.Valid() || unit.Collection != unit.Source.Coverage.Collection || rowGroupRows < 1 {
		return nil, 0, ErrEvidence
	}
	coverage := unit.Source.Coverage
	empty := coverage.ExpectedRecords == 0
	valid := `NOT ?::BOOLEAN AND tenant=? AND namespace=? AND collection=? AND table_uuid=?
AND source_snapshot<>'' AND (?::BOOLEAN OR source_snapshot=?) AND digest_key_id=?
AND extraction_version=? AND normalization_version=? AND field_id<>'' AND record_id<>''
AND length(value_digest)=64 AND occurrence_count>=1 AND value_type IS NOT NULL AND known_noise IS NOT NULL
AND (NOT known_noise OR value_type='string')`
	source := `SELECT ` + countSummaryValueKeys + `,record_id,known_noise,
CASE WHEN ` + valid + ` THEN occurrence_count ELSE error('` + countSummaryInvalidOccurrence + `') END AS occurrence_count
FROM (` + unit.SourceSQL + `) occurrence_source`
	args := []any{empty, coverage.Tenant, coverage.Namespace, coverage.Collection, coverage.Source.TableUUID,
		unit.Source.ContentRevision != "", coverage.Source.Snapshot, coverage.DigestKeyID, coverage.Extraction, coverage.Normalization}
	args = append(args, unit.SourceArgs...)
	work := filepath.Join(private, "record-ranges")
	if err := os.Mkdir(work, 0o700); err != nil {
		return nil, 0, err
	}
	initial := 1
	if coverage.ExpectedRecords >= countSummaryPartitionTargetRows {
		initial = countSummaryRadixFanout
	}
	var ranges []string
	var partitions int
	err := timeCountSummaryPhase(ctx, "count_summary_validate_and_route", func() error {
		if err := configureCountSummaryRouting(ctx, db); err != nil {
			return err
		}
		children, rows, err := writeCountSummarySplit(ctx, db, source, args, work, countSummaryRecordColumns, "record_id", initial, rowGroupRows)
		if err != nil {
			var native *duckdb.Error
			if errors.As(err, &native) && strings.HasSuffix(native.Msg, countSummaryInvalidOccurrence) {
				return errors.Join(ErrEvidence, err)
			}
			return err
		}
		if (rows == 0) != empty {
			return ErrEvidence
		}
		if empty {
			return os.RemoveAll(work)
		}
		partitions = max(initial, countSummaryPartitions(rows))
		ranges, err = splitCountSummaryRanges(ctx, db, children, countSummaryRecordColumns, "record_id", initial, partitions, rowGroupRows)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	return ranges, partitions, nil
}

func timeCountSummaryPhase(ctx context.Context, phase string, run func() error) error {
	observeFieldValuePhase(ctx, FieldValuePhaseEvent{Phase: phase + "_start", Success: true})
	return timeFieldValuePhase(ctx, phase, run)
}
