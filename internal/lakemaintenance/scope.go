package lakemaintenance

import (
	"errors"
	"fmt"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

const scopeProperty = "jsonstorage.maintenance.scope.v1"

// BucketScope is a trusted physical maintenance address, not a query predicate.
// It binds one bucket of a single-field spec to the exact published snapshot.
// Other layouts retain the existing unscoped path; no implicit layout migration.
type BucketScope struct {
	Snapshot int64
	SpecID   int
	Bucket   int32
}

func (s BucketScope) key() string {
	return fmt.Sprintf("snapshot=%d;spec=%d;bucket=%d", s.Snapshot, s.SpecID, s.Bucket)
}

// Bind at the job's first authoritative load, after process/catalog startup.
// A committed marker reuses its original scope. An uncommitted job binds exactly
// once; all later planning, validation and CAS remain on this frozen snapshot.
func bindCurrentScope(t *table.Table, operation string, requested BucketScope) (BucketScope, error) {
	for _, snap := range t.Metadata().Snapshots() {
		if snap.Summary == nil || snap.Summary.Properties[operationProperty] != operation {
			continue
		}
		var stored BucketScope
		key := snap.Summary.Properties[scopeProperty]
		if _, err := fmt.Sscanf(key, "snapshot=%d;spec=%d;bucket=%d", &stored.Snapshot, &stored.SpecID, &stored.Bucket); err != nil || stored.Snapshot <= 0 || key != stored.key() || stored.SpecID != requested.SpecID || stored.Bucket != requested.Bucket || snap.Summary.Properties[kindProperty] != "" && snap.Summary.Properties[kindProperty] != "data" {
			return requested, errors.New("maintenance job ID reused for another scope or kind")
		}
		return stored, nil
	}
	if t.CurrentSnapshot() == nil {
		return requested, ErrConflict
	}
	requested.Snapshot = t.CurrentSnapshot().SnapshotID
	return requested, nil
}

func (s BucketScope) filter(spec iceberg.PartitionSpec, schema *iceberg.Schema) (iceberg.BooleanExpression, error) {
	if s.Snapshot <= 0 || s.SpecID != spec.ID() || spec.NumFields() != 1 {
		return nil, errors.New("scope requires the current single-bucket partition spec")
	}
	f := spec.Field(0)
	bucket, ok := f.Transform.(iceberg.BucketTransform)
	if !ok || s.Bucket < 0 || int(s.Bucket) >= bucket.NumBuckets {
		return nil, errors.New("invalid bucket scope")
	}
	// Physical top-level aliases only; do not interpret nested user JSON names.
	for _, source := range schema.Fields() {
		if source.ID == f.SourceID() {
			return iceberg.EqualTo(iceberg.NewUnboundTransform(bucket, iceberg.Reference(source.Name)), s.Bucket), nil
		}
	}
	return nil, errors.New("scope source is not a top-level physical column")
}

func (s BucketScope) checkFile(f iceberg.DataFile, spec iceberg.PartitionSpec) error {
	if f == nil || int(f.SpecID()) != s.SpecID || spec.NumFields() != 1 {
		return errors.New("scoped planning returned another partition spec")
	}
	v, ok := f.Partition()[spec.Field(0).FieldID].(int32)
	if !ok || v != s.Bucket {
		return errors.New("scoped planning returned another bucket")
	}
	return nil
}

func (b *budget) allowPayloads(tasks []table.FileScanTask) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, task := range tasks {
		b.payloads[task.File.FilePath()] = true
		for _, d := range task.DeleteFiles {
			b.payloads[d.FilePath()] = true
		}
	}
}

func ioDelta(before, after IOStats) IOStats {
	return IOStats{MetadataCacheHits: after.MetadataCacheHits - before.MetadataCacheHits, Opens: after.Opens - before.Opens, ReadBytes: after.ReadBytes - before.ReadBytes,
		MetadataBytes: after.MetadataBytes - before.MetadataBytes, WriteBytes: after.WriteBytes - before.WriteBytes,
		ManifestListBytes: after.ManifestListBytes - before.ManifestListBytes}
}
