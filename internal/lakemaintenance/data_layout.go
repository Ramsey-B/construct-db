package lakemaintenance

import (
	"errors"

	"github.com/apache/iceberg-go/table/compaction"
)

const LargerDataLayout = "larger-v1"
const LargerDataLayoutV2 = "larger-v2"

// PostingDataLayoutV1 is the bounded rewrite profile for the value-digest
// posting sidecar. It differs from the generic layouts in two important ways:
// one turn may coalesce several independent hash buckets, and rewritten files
// retain a Parquet Bloom filter on value_digest. The profile is trusted
// deployment policy; it is never selected by a user/model query.
const PostingDataLayoutV1 = "postings-v1"

// OccurrenceDataLayoutV1 coalesces occurrence partitions using the existing
// bounded streaming rewrite and exact full-row comparison.
const OccurrenceDataLayoutV1 = "occurrences-v1"

// PostingSortedDataLayoutV1 replaces posting payloads with bounded runs sorted
// by value_digest. The ordering is a verified physical invariant: Parquet
// row-group min/max statistics can reject irrelevant ranges before payload
// reads. Iceberg remains the publication authority and exact occurrence rows
// remain relationship authority.
const PostingSortedDataLayoutV1 = "postings-sorted-v1"

// PostingSortedDataLayoutV2 keeps the same exact digest ordering and bounded
// rewrite contract while reducing Parquet row groups from 65,536 to 8,192 rows.
// Point membership probes therefore decode at most one eighth as many candidate
// rows without multiplying Iceberg data files or object-store requests.
const PostingSortedDataLayoutV2 = "postings-sorted-v2"
const dataLayoutProperty = "jsonstorage.maintenance.data-layout"

// DataLayoutBudgets returns hard per-job ceilings, not query or memory limits.
// The opt-in profile changes only admitted compressed input. Read/write/metadata
// limits and bounded internal row groups/batches remain unchanged.
func DataLayoutBudgets(layout string) (Budgets, error) {
	b := DefaultBudgets()
	switch layout {
	case "":
	case LargerDataLayout:
		// Leave 4 MiB below the shared write ceiling for encoding expansion
		// and commit manifests. Input size is not an output-size guarantee;
		// the hard write meter still refuses an unexpectedly large rewrite.
		b.InputBytes = 28 << 20
	case LargerDataLayoutV2:
		// This tier targets the documented 64-256 MiB query layout. The
		// compactor remains streaming and independently bounded; the input gap
		// below the write ceiling covers encoding variance and commit metadata.
		b.ReadBytes = 96 << 20
		b.WriteBytes = 80 << 20
		b.InputBytes = 64 << 20
	case PostingDataLayoutV1, OccurrenceDataLayoutV1:
		// A posting turn is deliberately large enough to amortize object-store
		// request latency while remaining well below the 2-GiB worker envelope.
		// The compactor streams eight-row Arrow batches and writes bounded 8-MiB
		// row groups, so these are I/O ceilings rather than retained-memory sizes.
		b.Opens = 1024
		b.ReadBytes = 320 << 20
		b.MetadataBytes = 16 << 20
		b.WriteBytes = 320 << 20
		b.DataFiles = 256
		b.DeleteFiles = 64
		b.InputBytes = 256 << 20
	case PostingSortedDataLayoutV1, PostingSortedDataLayoutV2:
		// A migration turn rewrites legacy files; a consolidation turn must also
		// be able to consume a complete current hash bucket. Resident sort memory
		// remains fixed; larger compressed input uses bounded prefix ranges and
		// disposable local spill.
		b.Opens = 2048
		b.ReadBytes = 1280 << 20
		b.MetadataBytes = 16 << 20
		b.WriteBytes = 2 << 30
		b.DataFiles = 256
		b.DeleteFiles = 64
		b.InputBytes = 1 << 30
	default:
		return Budgets{}, errors.New("unknown data layout")
	}
	return b, nil
}

func dataLayoutConfig(layout string) (compaction.Config, error) {
	c := compaction.DefaultConfig()
	c.TargetFileSizeBytes, c.MinFileSizeBytes, c.MaxFileSizeBytes, c.MinInputFiles = 1<<20, 1<<20, 2<<20, 2
	if _, err := DataLayoutBudgets(layout); err != nil {
		return c, err
	}
	if layout == LargerDataLayout {
		// Hysteresis matters: output can be below the target because each job
		// has a smaller input budget. Do not immediately select those files again.
		c.TargetFileSizeBytes, c.MinFileSizeBytes, c.MaxFileSizeBytes = 64<<20, 8<<20, 128<<20
	} else if layout == LargerDataLayoutV2 {
		c.TargetFileSizeBytes, c.MinFileSizeBytes, c.MaxFileSizeBytes = 96<<20, 24<<20, 192<<20
	} else if layout == PostingDataLayoutV1 || layout == OccurrenceDataLayoutV1 {
		c.TargetFileSizeBytes, c.MinFileSizeBytes, c.MaxFileSizeBytes = 256<<20, 64<<20, 512<<20
	} else if layout == PostingSortedDataLayoutV1 || layout == PostingSortedDataLayoutV2 {
		c.TargetFileSizeBytes, c.MinFileSizeBytes, c.MaxFileSizeBytes = 1<<30, 64<<20, 2<<30
	}
	return c, nil
}
