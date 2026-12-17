package lakemaintenance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func TestLargerDataLayoutHysteresis(t *testing.T) {
	for _, tc := range []struct {
		layout string
		sizes  []int64
	}{
		{LargerDataLayout, []int64{3 << 20, 3 << 20, 28 << 20, 32 << 20}},
		{LargerDataLayoutV2, []int64{12 << 20, 12 << 20, 72 << 20, 96 << 20}},
	} {
		c, _ := dataLayoutConfig(tc.layout)
		var tasks []table.FileScanTask
		for i, size := range tc.sizes {
			b, e := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData, fmt.Sprintf("s3://fixture/%d.parquet", i), iceberg.ParquetFile, nil, nil, nil, 1, size)
			if e != nil {
				t.Fatal(e)
			}
			tasks = append(tasks, table.FileScanTask{File: b.Build()})
		}
		p, e := c.PlanCompaction(tasks)
		if e != nil || len(p.Groups) != 1 || len(p.Groups[0].Tasks) != 2 || p.SkippedFiles != 2 {
			t.Fatal("larger outputs must not be immediately rewritten", tc.layout, p, e)
		}
	}
}

func TestDataLayoutPolicy(t *testing.T) {
	legacy, err := dataLayoutConfig("")
	if err != nil || legacy.TargetFileSizeBytes != 1<<20 || legacy.MinFileSizeBytes != 1<<20 || legacy.MaxFileSizeBytes != 2<<20 {
		t.Fatal("legacy changed", err)
	}
	larger, err := dataLayoutConfig(LargerDataLayout)
	if err != nil || larger.TargetFileSizeBytes != 64<<20 || larger.MinFileSizeBytes != 8<<20 || larger.MaxFileSizeBytes != 128<<20 || larger.MinInputFiles != 2 {
		t.Fatal("policy", err)
	}
	limits, err := DataLayoutBudgets(LargerDataLayout)
	want := DefaultBudgets()
	want.InputBytes = 28 << 20
	if err != nil || limits != want || !limits.within(want) || limits.valid() {
		t.Fatal("explicit input ceiling", limits, err)
	}
	largerV2, err := dataLayoutConfig(LargerDataLayoutV2)
	v2Limits, budgetErr := DataLayoutBudgets(LargerDataLayoutV2)
	if err != nil || budgetErr != nil || largerV2.TargetFileSizeBytes != 96<<20 || largerV2.MinFileSizeBytes != 24<<20 || largerV2.MaxFileSizeBytes != 192<<20 ||
		v2Limits.InputBytes != 64<<20 || v2Limits.ReadBytes != 96<<20 || v2Limits.WriteBytes != 80<<20 || !v2Limits.within(v2Limits) || v2Limits.valid() {
		t.Fatal("larger-v2 policy", largerV2, v2Limits, err, budgetErr)
	}
	postings, err := dataLayoutConfig(PostingDataLayoutV1)
	postingLimits, budgetErr := DataLayoutBudgets(PostingDataLayoutV1)
	if err != nil || budgetErr != nil || postings.TargetFileSizeBytes != 256<<20 || postings.MinFileSizeBytes != 64<<20 || postings.MaxFileSizeBytes != 512<<20 ||
		postingLimits.DataFiles != 256 || postingLimits.InputBytes != 256<<20 || postingLimits.ReadBytes != 320<<20 || postingLimits.WriteBytes != 320<<20 || postingLimits.Opens != 1024 || !postingLimits.within(postingLimits) {
		t.Fatal("posting policy", postings, postingLimits, err, budgetErr)
	}
	occurrences, err := dataLayoutConfig(OccurrenceDataLayoutV1)
	occurrenceLimits, budgetErr := DataLayoutBudgets(OccurrenceDataLayoutV1)
	if err != nil || budgetErr != nil || occurrences != postings || occurrenceLimits != postingLimits {
		t.Fatal("occurrence rewrite envelope", occurrences, occurrenceLimits, err, budgetErr)
	}
	sortedPostings, err := dataLayoutConfig(PostingSortedDataLayoutV1)
	sortedLimits, budgetErr := DataLayoutBudgets(PostingSortedDataLayoutV1)
	if err != nil || budgetErr != nil || sortedPostings.TargetFileSizeBytes != 1<<30 || sortedPostings.MinFileSizeBytes != 64<<20 || sortedPostings.MaxFileSizeBytes != 2<<30 ||
		sortedLimits.InputBytes != 1<<30 || sortedLimits.ReadBytes != 1280<<20 || sortedLimits.WriteBytes != 2<<30 || sortedLimits.Opens != 2048 || sortedLimits.DataFiles != 256 {
		t.Fatal("sorted posting policy", sortedPostings, sortedLimits, err, budgetErr)
	}
	sortedPostingsV2, err := dataLayoutConfig(PostingSortedDataLayoutV2)
	sortedLimitsV2, budgetErr := DataLayoutBudgets(PostingSortedDataLayoutV2)
	if err != nil || budgetErr != nil || sortedPostingsV2 != sortedPostings || sortedLimitsV2 != sortedLimits {
		t.Fatal("sorted posting v2 changed bounded rewrite policy", sortedPostingsV2, sortedLimitsV2, err, budgetErr)
	}
	limits.InputBytes++
	if limits.within(want) {
		t.Fatal("expanded ceiling")
	}
	limits = want
	limits.ReadBytes++
	if limits.within(want) {
		t.Fatal("read ceiling")
	}
	limits = want
	limits.WriteBytes++
	if limits.within(want) {
		t.Fatal("write ceiling")
	}
	for _, c := range []Config{{DataLayout: "unknown"}, {DataLayout: LargerDataLayout, Kind: "manifests", Budgets: want}, {DataLayout: LargerDataLayout, Scope: &BucketScope{}, Budgets: want}} {
		if _, e := Compact(context.Background(), c); e == nil {
			t.Fatal("invalid policy accepted")
		}
	}
}

func TestDataLayoutReplayIdentity(t *testing.T) {
	for _, stored := range []string{"", LargerDataLayout, LargerDataLayoutV2, PostingDataLayoutV1, PostingSortedDataLayoutV1, PostingSortedDataLayoutV2, OccurrenceDataLayoutV1} {
		schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
		meta, e := table.NewMetadata(schema, nil, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
		if e != nil {
			t.Fatal(e)
		}
		snap := &table.Snapshot{SnapshotID: 123, SequenceNumber: 1, TimestampMs: time.Now().UnixMilli(), ManifestList: "s3://fixture/list.avro", Summary: &table.Summary{Operation: table.OpReplace, Properties: iceberg.Properties{operationProperty: "job", dataLayoutProperty: stored}}}
		meta, e = table.UpdateTableMetadata(meta, []table.Update{table.NewAddSnapshotUpdate(snap), table.NewSetSnapshotRefUpdate("main", 123, table.BranchRef, 0, 0, 0)}, "")
		if e != nil {
			t.Fatal(e)
		}
		tbl := table.New(table.Identifier{"t"}, meta, "s3://fixture/meta", nil, nil)
		for _, requested := range []string{"", LargerDataLayout, LargerDataLayoutV2, PostingDataLayoutV1, PostingSortedDataLayoutV1, PostingSortedDataLayoutV2, OccurrenceDataLayoutV1} {
			id, found, e := findOperation(tbl, "job", "data", "", requested)
			if requested == stored {
				if e != nil || !found || id != 123 {
					t.Fatal("same-policy replay", e)
				}
			} else if e == nil {
				t.Fatal("cross-policy replay")
			}
		}
	}
}
