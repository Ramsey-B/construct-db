package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"
	"sort"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

const kindProperty = "jsonstorage.maintenance.kind"
const manifestTarget = 1 << 20
const manifestInputs = 32

func manifestKind(kind string) bool { return kind == "manifests" || kind == "bucket-manifests" }

// Selection inspects only the current manifest list, not payloads or historical
// snapshots. List enumeration itself remains subject to the shared I/O budget.
// One bounded group from the current spec; other specs/deletes stay untouched.
func selectManifests(all []iceberg.ManifestFile, spec int) map[string]bool {
	var candidates []iceberg.ManifestFile
	for _, m := range all {
		if m.ManifestContent() == iceberg.ManifestContentData && int(m.PartitionSpecID()) == spec && m.Length() > 0 && m.Length() <= manifestTarget/4 {
			candidates = append(candidates, m)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Length() != candidates[j].Length() {
			return candidates[i].Length() < candidates[j].Length()
		}
		return candidates[i].FilePath() < candidates[j].FilePath()
	})
	selected := map[string]bool{}
	var bytes int64
	for _, m := range candidates {
		if len(selected) == manifestInputs || bytes+m.Length() > manifestTarget {
			break
		}
		selected[m.FilePath()] = true
		bytes += m.Length()
	}
	return selected
}

func rewriteManifests(ctx context.Context, tbl *table.Table, b *budget, out *Result) error {
	fs, err := tbl.FS(ctx)
	if err != nil {
		return err
	}
	all, err := tbl.CurrentSnapshot().Manifests(fs)
	out.PlanningIO = b.snapshot()
	if err != nil {
		return err
	}
	out.PlannedManifests = len(all)
	selected := selectManifests(all, tbl.Metadata().DefaultPartitionSpec())
	clustered := out.Kind == "bucket-manifests"
	if clustered {
		selected = selectBucketManifests(all, tbl.Metadata().DefaultPartitionSpec())
	}
	out.SelectedManifests = len(selected)
	var inputs []iceberg.ManifestFile
	for _, m := range all {
		if selected[m.FilePath()] {
			inputs = append(inputs, m)
		}
	}
	var oldLayout bucketManifestLayout
	if clustered {
		oldLayout, err = inspectBucketManifests(fs, inputs, tbl.Spec())
		out.PlanningIO = b.snapshot()
		if err != nil {
			return err
		}
	}
	if len(selected) == 0 || !clustered && len(selected) < 2 || clustered && oldLayout.optimal() {
		out.Noop, out.After = true, out.Before
		return nil
	}
	tx := tbl.NewTransaction()
	opts := []table.RewriteManifestsOpt{table.WithManifestTargetSize(manifestTarget), table.WithRewriteManifestPredicate(func(m iceberg.ManifestFile) bool { return selected[m.FilePath()] })}
	if clustered {
		opts = append(opts, table.WithRewriteManifestClusterBy(func(f iceberg.DataFile) any {
			key, e := manifestBucket(f, tbl.Spec())
			if e != nil {
				return nil // upstream rejects invalid keys, never coalesces them
			}
			return key
		}))
	}
	r, err := tx.RewriteManifests(ctx, opts...)
	if err != nil {
		return err
	}
	if r.IsNoOp() {
		out.Noop, out.After = true, out.Before
		return nil
	}
	if len(r.RewrittenManifests) != len(selected) || !clustered && len(r.AddedManifests) >= len(r.RewrittenManifests) {
		return errors.New("manifest rewrite did not reduce the bounded input set")
	}
	for _, m := range r.RewrittenManifests {
		if !selected[m.FilePath()] {
			return errors.New("manifest rewrite escaped selection")
		}
	}
	oldFiles, err := manifestEntries(fs, r.RewrittenManifests)
	if err != nil {
		return err
	}
	newFiles, err := manifestEntries(fs, r.AddedManifests)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(oldFiles, newFiles) {
		return errors.New("manifest rewrite changed file metadata or sequence evidence")
	}
	if clustered {
		layout, e := inspectBucketManifests(fs, r.AddedManifests, tbl.Spec())
		if e != nil {
			return e
		}
		if !layout.optimal() || len(r.AddedManifests) > manifestInputs {
			return errors.New("manifest clustering did not produce bounded bucket-pure outputs")
		}
	}
	out.VerifiedManifestFiles = len(oldFiles)
	beforeCommit := b.snapshot()
	out.RewriteIO = ioDelta(out.PlanningIO, beforeCommit)
	if _, err = tx.Commit(ctx); err != nil {
		return err
	}
	out.CommitIO = ioDelta(beforeCommit, b.snapshot())
	out.RemovedManifests, out.AddedManifests = len(r.RewrittenManifests), len(r.AddedManifests)
	return nil
}

// Check complete v2 file identity/statistics and effective sequence inheritance
// before commit. Status may change ADDED -> EXISTING; provenance must not.
// At most 10,000 live entries per job, in addition to byte/open/deadline caps.
func manifestEntries(fs icebergio.IO, manifests []iceberg.ManifestFile) (map[string][32]byte, error) {
	return manifestEntriesLimited(fs, manifests, 10000)
}

func manifestEntriesLimited(fs icebergio.IO, manifests []iceberg.ManifestFile, limit int) (map[string][32]byte, error) {
	out := map[string][32]byte{}
	for _, m := range manifests {
		for e, err := range m.Entries(fs, true) {
			if err != nil {
				return nil, err
			}
			f := e.DataFile()
			if len(out) >= limit {
				return nil, ErrBudget
			}
			if _, exists := out[f.FilePath()]; exists {
				return nil, errors.New("duplicate live manifest file")
			}
			wire, err := json.Marshal([]any{e.SnapshotID(), e.SequenceNum(), e.FileSequenceNum(),
				f.ContentType(), f.FilePath(), f.FileFormat(), f.Partition(), f.Count(), f.FileSizeBytes(),
				f.ColumnSizes(), f.ValueCounts(), f.NullValueCounts(), f.NaNValueCounts(), f.DistinctValueCounts(),
				f.LowerBoundValues(), f.UpperBoundValues(), f.KeyMetadata(), f.SplitOffsets(), f.EqualityFieldIDs(), f.SortOrderID(), f.SpecID()})
			if err != nil {
				return nil, err
			}
			out[f.FilePath()] = sha256.Sum256(wire)
		}
	}
	return out, nil
}

// The pinned RewriteManifests API has no snapshot-property option. Decorate only
// the catalog wire update with the recovery marker, preserving all other JSON
// fields and the upstream runtime update/serialization/commit machinery. No
// float decoding of snapshot IDs, no table-property ledger, no retry/rebase.
type markedUpdate struct {
	table.Update
	wire []byte
}

func (u markedUpdate) MarshalJSON() ([]byte, error) { return u.wire, nil }

func markManifestCommit(updates []table.Update, base int64, operation string, kinds ...string) ([]table.Update, error) {
	kind := "manifests"
	if len(kinds) != 0 {
		kind = kinds[0]
	}
	if !manifestKind(kind) {
		return nil, errors.New("invalid manifest operation kind")
	}
	out := append([]table.Update(nil), updates...)
	count := 0
	for i, u := range updates {
		if u.Action() != table.UpdateAddSnapshot {
			continue
		}
		count++
		wire, err := json.Marshal(u)
		if err != nil {
			return nil, err
		}
		var check struct {
			Snapshot table.Snapshot `json:"snapshot"`
		}
		if err = json.Unmarshal(wire, &check); err != nil {
			return nil, err
		}
		s := check.Snapshot
		if s.ParentSnapshotID == nil || *s.ParentSnapshotID != base || s.Summary == nil || s.Summary.Operation != table.OpReplace {
			return nil, errors.New("unexpected manifest snapshot update")
		}
		var root, snapshot, summary map[string]json.RawMessage
		if err = json.Unmarshal(wire, &root); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(root["snapshot"], &snapshot); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(snapshot["summary"], &summary); err != nil {
			return nil, err
		}
		if _, exists := summary[operationProperty]; exists {
			return nil, errors.New("manifest operation marker already set")
		}
		summary[operationProperty], _ = json.Marshal(operation)
		summary[kindProperty], _ = json.Marshal(kind)
		// rewriteManifests compares exact file metadata/sequence evidence before
		// committing through this adapter; legacy snapshots lack this marker.
		summary[recordIdentityProperty], _ = json.Marshal(recordIdentityVersion)
		summary[recordContentProperty], _ = json.Marshal(recordContentVersion)
		snapshot["summary"], _ = json.Marshal(summary)
		root["snapshot"], _ = json.Marshal(snapshot)
		wire, err = json.Marshal(root)
		if err != nil {
			return nil, err
		}
		out[i] = markedUpdate{Update: u, wire: wire}
	}
	if count != 1 {
		return nil, errors.New("expected exactly one manifest rewrite snapshot")
	}
	return out, nil
}
