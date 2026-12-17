package lakemaintenance

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func smallPostingTask(t *testing.T, index, bucket int, lower, upper byte, size int64, counts ...int64) table.FileScanTask {
	t.Helper()
	rows := int64(1)
	if len(counts) != 0 {
		rows = counts[0]
	}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{8}, FieldID: 1000,
		Name: "digest_bucket", Transform: iceberg.BucketTransform{NumBuckets: 32}})
	b, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
		fmt.Sprintf("s3://fixture/data/postings-sorted-v2/%d.parquet", index), iceberg.ParquetFile,
		map[int]any{1000: int32(bucket)}, nil, nil, rows, size)
	if err != nil {
		t.Fatal(err)
	}
	return table.FileScanTask{File: b.LowerBoundValues(map[int][]byte{8: bytes.Repeat([]byte{lower}, 64)}).
		UpperBoundValues(map[int][]byte{8: bytes.Repeat([]byte{upper}, 64)}).Build()}
}

func TestSortedPostingSmallRunsStayBoundedAndContiguous(t *testing.T) {
	policy, _ := dataLayoutConfig(PostingSortedDataLayoutV2)
	tasks := []table.FileScanTask{
		smallPostingTask(t, 4, 0, 'd', 'f', 4096, 3000),
		smallPostingTask(t, 2, 0, '4', '8', 4096, 3000),
		smallPostingTask(t, 1, 0, '0', '3', 4096, 3000),
		smallPostingTask(t, 3, 0, '9', 'c', 4096, 3000),
	}
	plan, err := planDataCompaction(tasks, policy, PostingSortedDataLayoutV2, 8)
	if err != nil || len(plan.Groups) != 2 {
		t.Fatalf("row bound did not split runs: groups=%d err=%v", len(plan.Groups), err)
	}
	for _, g := range plan.Groups {
		if len(g.Tasks) != 2 {
			t.Fatal("run exceeds one output row group")
		}
		// Simulate arbitrary planner ordering before the execution budget takes
		// only a prefix. The selected prefix must not straddle an unselected file.
		g.Tasks[0], g.Tasks[1] = g.Tasks[1], g.Tasks[0]
		if err = sortPostingCompactionTasks(g.Tasks, 8); err != nil ||
			bytes.Compare(g.Tasks[0].File.UpperBoundValues()[8], g.Tasks[1].File.LowerBoundValues()[8]) >= 0 {
			t.Fatal("bounded selection destroyed range order", err)
		}
	}
}

func TestSortedPostingCompactsSmallDisjointFiles(t *testing.T) {
	policy, err := dataLayoutConfig(PostingSortedDataLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	// The retained failure has 14–16 disjoint, 3–8 KB files per bucket.
	var tasks []table.FileScanTask
	for bucket := 0; bucket < 32; bucket++ {
		for i, c := range []byte("0123456789abcdef") {
			tasks = append(tasks, smallPostingTask(t, bucket*16+i, bucket, c, c, 4096))
		}
	}
	plan, err := planDataCompaction(tasks, policy, PostingSortedDataLayoutV2, 8)
	if err != nil || len(plan.Groups) != 32 {
		t.Fatalf("tiny sorted files must consolidate: groups=%d err=%v", len(plan.Groups), err)
	}
	for _, group := range plan.Groups {
		if len(group.Tasks) != 16 || group.TotalSizeBytes != 16*4096 {
			t.Fatalf("partition lost or crossed: %+v", group)
		}
	}
}

func TestSortedPostingSmallFilesRespectHealthyRanges(t *testing.T) {
	policy, _ := dataLayoutConfig(PostingSortedDataLayoutV2)
	tasks := []table.FileScanTask{
		smallPostingTask(t, 1, 0, '0', '1', 4096),
		smallPostingTask(t, 2, 0, '2', '3', 4096),
		smallPostingTask(t, 3, 0, '4', '9', policy.MinFileSizeBytes),
		smallPostingTask(t, 4, 0, 'a', 'b', 4096),
		smallPostingTask(t, 5, 0, 'c', 'd', 4096),
		smallPostingTask(t, 6, 1, '0', 'f', 4096),
	}
	plan, err := planDataCompaction(tasks, policy, PostingSortedDataLayoutV2, 8)
	if err != nil || len(plan.Groups) != 2 {
		t.Fatalf("healthy range must separate two small runs: groups=%d err=%v", len(plan.Groups), err)
	}
	for _, group := range plan.Groups {
		if len(group.Tasks) != 2 || group.TotalSizeBytes != 8192 {
			t.Fatalf("healthy file or isolated bucket selected: %+v", group)
		}
	}
	// Once each run is consolidated, do not repeatedly rewrite the one small
	// file on either side of the healthy range, or the single file in bucket 1.
	settled := []table.FileScanTask{smallPostingTask(t, 7, 0, '0', '3', 8192), tasks[2],
		smallPostingTask(t, 8, 0, 'a', 'd', 8192), tasks[5]}
	plan, err = planDataCompaction(settled, policy, PostingSortedDataLayoutV2, 8)
	if err != nil || len(plan.Groups) != 0 {
		t.Fatalf("settled files selected repeatedly: groups=%d err=%v", len(plan.Groups), err)
	}
}
