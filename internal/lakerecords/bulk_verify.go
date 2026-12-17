package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

type BulkVerification struct {
	Segments     int   `json:"segments"`
	Rows         int64 `json:"rows"`
	RawBytes     int64 `json:"raw_bytes"`
	ProfileBytes int64 `json:"profile_bytes"`
	FileBytes    int64 `json:"file_bytes"`
	liveRows     int64 // Verified non-tombstone rows, independent of the manifest's physical row count.
}

// LoadBulkPlan performs the complete immutable handoff validation and returns a
// digest over the exact manifest bytes. The digest is the durable publication
// identity; callers must never substitute a digest reconstructed from decoded
// JSON because whitespace and duplicate-key changes would then be invisible.
func LoadBulkPlan(ctx context.Context, dir string) (BulkPlan, string, BulkVerification, error) {
	var plan BulkPlan
	var verification BulkVerification
	manifestPath := filepath.Join(dir, "manifest.json")
	info, err := os.Lstat(manifestPath)
	if err != nil || !info.Mode().IsRegular() {
		return plan, "", verification, errors.New("bulk manifest must be a regular file")
	}
	manifest, err := os.ReadFile(manifestPath)
	if err != nil {
		return plan, "", verification, err
	}
	if json.Unmarshal(manifest, &plan) != nil {
		return plan, "", verification, errors.New("invalid bulk plan manifest")
	}
	verification, err = VerifyBulkPlanDeep(ctx, dir)
	if err != nil {
		return plan, "", verification, err
	}
	digest := sha256.Sum256(manifest)
	return plan, hex.EncodeToString(digest[:]), verification, nil
}

// VerifyBulkPlanDeep reloads an immutable plan from its manifest and checks every
// Parquet row. Strict in-partition ordering plus deterministic hash ownership
// proves global record-ID uniqueness without an O(collection records) map.
func VerifyBulkPlanDeep(ctx context.Context, dir string) (BulkVerification, error) {
	var result BulkVerification
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return result, err
	}
	var plan BulkPlan
	if json.Unmarshal(manifest, &plan) != nil || plan.Version != bulkPlanVersion || plan.Collection.Validate() != nil || plan.Partitions < 1 || plan.Partitions > 256 || plan.Partitions&(plan.Partitions-1) != 0 || plan.LiveRows < 1 || plan.InputRows < plan.LiveRows || plan.SupersededRows != plan.InputRows-plan.LiveRows {
		return result, errors.New("invalid bulk plan manifest")
	}
	seenPartitions := map[int]bool{}
	for _, segment := range plan.Segments {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		var partition int
		if _, err := fmt.Sscanf(segment.Path, "part-%06d.parquet", &partition); err != nil || segment.Path != fmt.Sprintf("part-%06d.parquet", partition) || partition < 0 || partition >= plan.Partitions || seenPartitions[partition] || segment.Rows < 1 || segment.FileBytes < 1 || len(segment.SHA256) != 64 {
			return result, errors.New("invalid bulk segment manifest entry")
		}
		seenPartitions[partition] = true
		path := filepath.Join(dir, segment.Path)
		if filepath.Dir(path) != filepath.Clean(dir) {
			return result, errors.New("bulk segment escapes plan directory")
		}
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() {
			return result, errors.New("bulk segment must be a regular file")
		}
		if err := verifyBulkSegment(ctx, path, partition, plan, segment, &result); err != nil {
			return result, fmt.Errorf("verify %s: %w", segment.Path, err)
		}
	}
	if result.Segments != len(plan.Segments) || result.Rows != plan.LiveRows {
		return result, errors.New("bulk plan totals differ from segments")
	}
	return result, nil
}

func verifyBulkSegment(ctx context.Context, path string, partition int, plan BulkPlan, segment BulkSegment, result *BulkVerification) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		f.Close()
		return err
	}
	if n != segment.FileBytes || hex.EncodeToString(h.Sum(nil)) != segment.SHA256 {
		f.Close()
		return errors.New("segment byte evidence mismatch")
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	reader, err := file.NewParquetReader(f)
	if err != nil {
		f.Close()
		return err
	}
	if reader.NumRows() != segment.Rows {
		reader.Close()
		f.Close()
		return errors.New("Parquet row count differs from manifest")
	}
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: 4096}, memory.DefaultAllocator)
	if err != nil {
		reader.Close()
		f.Close()
		return err
	}
	records, err := arrowReader.GetRecordReader(ctx, nil, nil)
	if err != nil {
		reader.Close()
		f.Close()
		return err
	}
	var rows, liveRows, rawBytes, profileBytes int64
	lastID := ""
	for records.Next() {
		record := records.RecordBatch()
		if record.NumCols() != 10 {
			err = errors.New("unexpected bulk Parquet column count")
			break
		}
		tenant, ok0 := record.Column(0).(*array.String)
		collection, ok1 := record.Column(1).(*array.String)
		ids, ok2 := record.Column(2).(*array.String)
		revisions, ok3 := record.Column(3).(*array.Int64)
		operations, ok4 := record.Column(4).(*array.String)
		deleted, ok5 := record.Column(5).(*array.Boolean)
		raw, ok6 := record.Column(6).(*array.Binary)
		digests, ok7 := record.Column(7).(*array.String)
		profiles, ok8 := record.Column(8).(*array.Binary)
		projected, ok9 := record.Column(9).(*array.Boolean)
		if !ok0 || !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 || !ok7 || !ok8 || !ok9 {
			err = errors.New("unexpected bulk Parquet column types")
			break
		}
		for _, column := range []interface{ NullN() int }{tenant, collection, ids, revisions, operations, deleted, raw, digests, profiles, projected} {
			if column.NullN() != 0 {
				err = errors.New("null in required bulk column")
				break
			}
		}
		if err != nil {
			break
		}
		for i := 0; i < int(record.NumRows()); i++ {
			id, operation := ids.Value(i), operations.Value(i)
			if id == "" || operation == "" || (lastID != "" && strings.Compare(lastID, id) >= 0) || bulkRecordPartition(id, plan.Partitions) != partition {
				err = errors.New("record identity ordering or partition mismatch")
				break
			}
			lastID = id
			body, profile := raw.Value(i), profiles.Value(i)
			bodyDigest := sha256.Sum256(body)
			if tenant.Value(i) != plan.Collection.TenantID || collection.Value(i) != plan.Collection.CollectionID || revisions.Value(i) < 1 || projected.Value(i) || digests.Value(i) != hex.EncodeToString(bodyDigest[:]) {
				err = errors.New("record base contract mismatch")
				break
			}
			if deleted.Value(i) {
				if len(body) != 0 || len(profile) != 0 {
					err = errors.New("invalid bulk tombstone")
					break
				}
			} else {
				var evidence recordEvidenceDocument
				if !utf8.Valid(body) || !json.Valid(body) || json.Unmarshal(profile, &evidence) != nil || evidence.Version != RecordEvidenceVersion || evidence.Source.Collection != plan.Collection || evidence.Source.Slice != id || evidence.Source.Snapshot != fmt.Sprint(revisions.Value(i)) || (!evidence.Complete && len(evidence.Reasons) == 0) {
					err = errors.New("invalid raw data or record evidence")
					break
				}
				liveRows++
			}
			rows++
			rawBytes += int64(len(body))
			profileBytes += int64(len(profile))
		}
		if err != nil {
			break
		}
	}
	if err == nil {
		err = records.Err()
	}
	records.Release()
	err = errors.Join(err, reader.Close())
	if err != nil {
		return err
	}
	if rows != segment.Rows || rawBytes != segment.RawBytes || profileBytes != segment.ProfileBytes {
		return errors.New("segment logical totals differ from manifest")
	}
	result.Segments++
	result.Rows += rows
	result.liveRows += liveRows
	result.RawBytes += rawBytes
	result.ProfileBytes += profileBytes
	result.FileBytes += n
	return nil
}
