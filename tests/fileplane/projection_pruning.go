package fileplane

// Conservative whole-slice pruning from pinned Iceberg v2 file metrics. This is
// not an index of record values and cannot establish same-element correlation.
import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

type projectedSlices struct{ Left, Right []string }

var errProjectionWorkUnit = fmt.Errorf("%w: projected work-unit file budget", ErrRelational)

type ProjectionPruning struct {
	SourceSlices   int   `json:"source_slices"`
	LeftSlices     int   `json:"left_slices"`
	RightSlices    int   `json:"right_slices"`
	SkippedSlices  int   `json:"skipped_slices"`
	ExaminedFiles  int   `json:"examined_files"`
	ExaminedBytes  int64 `json:"examined_bytes"`
	SelectedFiles  int   `json:"selected_files"`
	SelectedBytes  int64 `json:"selected_bytes"`
	InventoryOpens int   `json:"inventory_opens"`
	InventoryBytes int64 `json:"inventory_bytes"`
}

type stringFilePredicate struct {
	field int
	value string
}

// Iceberg v2 string bounds are conservative UTF-8 byte bounds, not necessarily
// exact extrema (writers may truncate them). Missing/malformed evidence retains
// the file. Never call this for equality-delete exclusion.
// https://iceberg.apache.org/spec/#data-files
func stringFileMayMatch(df iceberg.DataFile, predicates []stringFilePredicate) bool {
	if df.ContentType() != iceberg.EntryContentData || df.Count() <= 0 {
		return true
	}
	for _, p := range predicates {
		lo, hasLo := df.LowerBoundValues()[p.field]
		hi, hasHi := df.UpperBoundValues()[p.field]
		if (hasLo && !utf8.Valid(lo)) || (hasHi && !utf8.Valid(hi)) || (hasLo && hasHi && bytes.Compare(lo, hi) > 0) {
			continue
		}
		n, nok := df.ValueCounts()[p.field]
		nulls, zok := df.NullValueCounts()[p.field]
		if (nok && n != df.Count()) || (zok && (nulls < 0 || nulls > df.Count())) {
			continue
		}
		if nok && zok && nulls == n && (hasLo || hasHi) {
			continue
		}
		// Flat scalar slots only. Contradictory counts are not absence evidence.
		if nok && zok && n == df.Count() && n > 0 && nulls == n && !hasLo && !hasHi {
			return false
		}
		if hasLo && bytes.Compare([]byte(p.value), lo) < 0 {
			return false
		}
		if hasHi && bytes.Compare([]byte(p.value), hi) > 0 {
			return false
		}
	}
	return true
}

func projectionFilePredicates(c RelationalContext, proposal CollectionQueryProposal, left, right StringProjection) ([]stringFilePredicate, []stringFilePredicate, error) {
	schema := projectedCollectionSchema("items")
	fieldID := func(name string) int { f, _ := schema.FindFieldByName(name); return f.ID }
	l := []stringFilePredicate{{fieldID("tenant"), left.Scope.TenantID}, {fieldID("collection"), left.Scope.CollectionID}}
	r := []stringFilePredicate{{fieldID("tenant"), right.Scope.TenantID}, {fieldID("collection"), right.Scope.CollectionID}}
	for _, pred := range proposal.Predicates {
		f, e := relationField(c, left.Scope.CollectionID, pred.Field)
		if e != nil {
			return nil, nil, e
		}
		found := false
		for i, path := range left.Paths {
			if path == f.Path {
				l = append(l, stringFilePredicate{fieldID(fmt.Sprintf("s%d", i)), pred.Value})
				found = true
				break
			}
		}
		if !found {
			return nil, nil, ErrRelational
		}
	}
	return l, r, nil
}

// One bounded manifest-list pass, and each relevant manifest at most once, for
// the <=16 admitted collection slices. Only whole slices are excluded: all live data AND
// equality-delete files remain admitted in every selected slice. Query SQL uses
// these same left/right slice sets, so admission and execution cannot diverge.
func (p *Plane) planProjectedSlices(ctx context.Context, pair RoutedPublication, meta table.Metadata, slices []string, c RelationalContext, proposal CollectionQueryProposal, left, right StringProjection) (projectedSlices, ProjectionPruning, error) {
	var selected projectedSlices
	evidence := ProjectionPruning{SourceSlices: len(slices)}
	if len(slices) == 0 || len(slices) > 16 || !meta.CurrentSchema().Equals(projectedCollectionSchema("items")) || meta.Version() != 2 || meta.CurrentSnapshot() == nil || meta.CurrentSnapshot().SnapshotID != pair.ItemsSnapshot {
		return selected, evidence, ErrRelational
	}
	spec := meta.PartitionSpec()
	if len(meta.PartitionSpecs()) != 1 || spec.NumFields() != 1 {
		return selected, evidence, ErrRelational
	}
	part := spec.Field(0)
	field, _ := meta.CurrentSchema().FindFieldByName("slice")
	if len(part.SourceIDs) != 1 || part.SourceIDs[0] != field.ID || part.Transform.String() != "identity" {
		return selected, evidence, ErrRelational
	}
	lpred, rpred, err := projectionFilePredicates(c, proposal, left, right)
	if err != nil {
		return selected, evidence, err
	}
	type inventory struct {
		files       int
		bytes       int64
		left, right bool
	}
	inventories := map[string]*inventory{}
	for _, slice := range slices {
		if slice == "" || inventories[slice] != nil {
			return selected, evidence, ErrRelational
		}
		inventories[slice] = &inventory{}
	}
	fs, err := iceio.LoadFS(ctx, p.Props, pair.ItemsLocation)
	if err != nil {
		return selected, evidence, err
	}
	bounded := &maintenancePlanningIO{IO: fs}
	manifests, err := meta.CurrentSnapshot().Manifests(bounded)
	if err != nil {
		return selected, evidence, err
	}
	if len(manifests) > 4096 {
		return selected, evidence, fmt.Errorf("projection manifest header budget")
	}
	seenManifests, seenFiles := map[string]bool{}, map[string]bool{}
	entries := 0
	needRight := strings.HasPrefix(proposal.Result, "right_")
	for _, mf := range manifests {
		if int(mf.PartitionSpecID()) != spec.ID() {
			return selected, evidence, ErrRelational
		}
		if seenManifests[mf.FilePath()] {
			return selected, evidence, fmt.Errorf("duplicate projection manifest")
		}
		seenManifests[mf.FilePath()] = true
		may := false
		for slice := range inventories {
			may = may || partitionManifestMayMatch(mf, slice)
		}
		if !may {
			continue
		}
		for entry, e := range mf.Entries(bounded, false) {
			if e != nil {
				return selected, evidence, e
			}
			entries++
			if entries > 4096 {
				return selected, evidence, fmt.Errorf("projection manifest entry budget")
			}
			if entry.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			df := entry.DataFile()
			slice, ok := df.Partition()[part.FieldID].(string)
			if !ok {
				return selected, evidence, ErrRelational
			}
			inv := inventories[slice]
			if inv == nil {
				continue
			}
			if seenFiles[df.FilePath()] || df.FileSizeBytes() <= 0 {
				return selected, evidence, ErrRelational
			}
			seenFiles[df.FilePath()] = true
			if df.ContentType() != iceberg.EntryContentData && df.ContentType() != iceberg.EntryContentEqDeletes {
				return selected, evidence, ErrRelational
			}
			if df.FileSizeBytes() > math.MaxInt64-evidence.ExaminedBytes {
				return selected, evidence, ErrRelational
			}
			inv.files++
			inv.bytes += df.FileSizeBytes()
			evidence.ExaminedFiles++
			evidence.ExaminedBytes += df.FileSizeBytes()
			if df.ContentType() == iceberg.EntryContentData {
				inv.left = inv.left || stringFileMayMatch(df, lpred)
				inv.right = inv.right || (needRight && stringFileMayMatch(df, rpred))
			}
		}
	}
	for slice, inv := range inventories {
		if inv.left {
			selected.Left = append(selected.Left, slice)
		}
		if inv.right {
			selected.Right = append(selected.Right, slice)
		}
		if !inv.left && !inv.right {
			evidence.SkippedSlices++
			continue
		}
		if inv.files > 8 || inv.bytes > 4<<20 {
			return selected, evidence, fmt.Errorf("projection selected partition input budget")
		}
		evidence.SelectedFiles += inv.files
		evidence.SelectedBytes += inv.bytes
	}
	sort.Strings(selected.Left)
	sort.Strings(selected.Right)
	evidence.LeftSlices = len(selected.Left)
	evidence.RightSlices = len(selected.Right)
	evidence.InventoryOpens, evidence.InventoryBytes = bounded.opens, bounded.bytes
	if evidence.SelectedBytes > 8<<20 {
		return selected, evidence, ErrRelational
	}
	if evidence.SelectedFiles > 32 {
		return selected, evidence, errProjectionWorkUnit
	}
	return selected, evidence, nil
}
