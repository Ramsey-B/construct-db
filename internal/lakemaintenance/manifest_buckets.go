package lakemaintenance

import (
	"encoding/binary"
	"errors"
	"sort"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
)

// Select actionable groups from native list bounds before entry I/O. Pure,
// unique buckets need no rewrite; wide/unknown bounds are conservative. Sorted
// interval prefixes avoid a quadratic manifest-pair comparison. The ordinary
// input count/byte limits still apply, so this is a bounded pass, not a scheduler.
func selectBucketManifests(all []iceberg.ManifestFile, spec int) map[string]bool {
	type interval struct{ lo, hi int32 }
	var spans []interval
	pure := map[int32]int{}
	unknown := false
	bounds := func(m iceberg.ManifestFile) (int32, int32, bool) {
		p := m.Partitions()
		if len(p) != 1 || p[0].ContainsNull || p[0].LowerBound == nil || p[0].UpperBound == nil || len(*p[0].LowerBound) != 4 || len(*p[0].UpperBound) != 4 {
			return 0, 0, false
		}
		lo, hi := int32(binary.LittleEndian.Uint32(*p[0].LowerBound)), int32(binary.LittleEndian.Uint32(*p[0].UpperBound))
		return lo, hi, lo >= 0 && hi >= lo
	}
	var data []iceberg.ManifestFile
	for _, m := range all {
		if m.ManifestContent() != iceberg.ManifestContentData || int(m.PartitionSpecID()) != spec {
			continue
		}
		data = append(data, m)
		lo, hi, known := bounds(m)
		if !known {
			unknown = true
		} else if lo == hi {
			pure[lo]++
		} else {
			spans = append(spans, interval{lo, hi})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].lo < spans[j].lo })
	for i := 1; i < len(spans); i++ {
		if spans[i-1].hi > spans[i].hi {
			spans[i].hi = spans[i-1].hi
		}
	}
	var actionable []iceberg.ManifestFile
	for _, m := range data {
		lo, hi, known := bounds(m)
		possible := sort.Search(len(spans), func(i int) bool { return spans[i].lo > lo }) - 1
		if !known || lo != hi || unknown || pure[lo] > 1 || possible >= 0 && spans[possible].hi >= lo {
			actionable = append(actionable, m)
		}
	}
	return selectManifests(actionable, spec)
}

// Bound simultaneous upstream cluster writers independently of file/byte limits.
// Clustering is opt-in and supports the same single-bucket spec as scoped data
// maintenance. Unknown/null/invalid partitions reject; none become bucket zero.
func manifestBucket(f iceberg.DataFile, spec iceberg.PartitionSpec) (int32, error) {
	if spec.NumFields() != 1 || f == nil || int(f.SpecID()) != spec.ID() || f.ContentType() != iceberg.EntryContentData {
		return 0, errors.New("manifest clustering requires data in the current single-bucket spec")
	}
	transform, ok := spec.Field(0).Transform.(iceberg.BucketTransform)
	if !ok {
		return 0, errors.New("manifest clustering requires a bucket transform")
	}
	v, ok := f.Partition()[spec.Field(0).FieldID].(int32)
	if !ok || v < 0 || int(v) >= transform.NumBuckets {
		return 0, errors.New("invalid manifest bucket value")
	}
	return v, nil
}

type bucketManifestLayout struct {
	perBucket map[int32]int
	wide      bool
}

func (l bucketManifestLayout) optimal() bool {
	if l.wide {
		return false
	}
	for _, count := range l.perBucket {
		if count > 1 {
			return false
		}
	}
	return true
}

// Inspect actual live entries, not just potentially wide/absent list summaries.
// Runs before opening upstream cluster writers and again before publication.
// The output check also requires exact native summaries, which drive pruning.
func inspectBucketManifests(fs icebergio.IO, manifests []iceberg.ManifestFile, spec iceberg.PartitionSpec) (bucketManifestLayout, error) {
	l := bucketManifestLayout{perBucket: map[int32]int{}}
	if spec.NumFields() != 1 {
		return l, errors.New("manifest clustering requires a single-bucket spec")
	}
	if _, ok := spec.Field(0).Transform.(iceberg.BucketTransform); !ok {
		return l, errors.New("manifest clustering requires a bucket transform")
	}
	entries := 0
	for _, m := range manifests {
		if int(m.PartitionSpecID()) != spec.ID() || m.ManifestContent() != iceberg.ManifestContentData {
			return l, errors.New("manifest clustering escaped data spec")
		}
		buckets := map[int32]bool{}
		for entry, err := range m.Entries(fs, true) {
			if err != nil {
				return l, err
			}
			entries++
			if entries > 10000 {
				return l, ErrBudget
			}
			bucket, err := manifestBucket(entry.DataFile(), spec)
			if err != nil {
				return l, err
			}
			buckets[bucket] = true
			if _, exists := l.perBucket[bucket]; !exists {
				if len(l.perBucket) == manifestInputs {
					return l, ErrBudget
				}
				l.perBucket[bucket] = 0
			}
		}
		if len(buckets) > 1 {
			l.wide = true
		}
		for bucket := range buckets {
			l.perBucket[bucket]++
			bounds := m.Partitions()
			if len(buckets) == 1 && (len(bounds) != 1 || bounds[0].ContainsNull || !exactBucketBound(bounds[0].LowerBound, bucket) || !exactBucketBound(bounds[0].UpperBound, bucket)) {
				l.wide = true // one-bucket contents with unhelpful bounds also need repair
			}
		}
	}
	return l, nil
}

func exactBucketBound(bound *[]byte, bucket int32) bool {
	return bound != nil && len(*bound) == 4 && int32(binary.LittleEndian.Uint32(*bound)) == bucket
}
