//go:build scopedcommit

package lakemaintenance

import (
	"context"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func scopePositionDeleteRewrite(ctx context.Context, tx *table.Transaction, s *BucketScope, old []iceberg.DataFile, added iceberg.DataFile, props iceberg.Properties) error {
	return tx.ReplacePositionDeletesInExclusiveBucket(ctx, s.Snapshot, s.SpecID, s.Bucket, old, added, props)
}

func scopeRewrite(r *table.RewriteFiles, s *BucketScope) error {
	r.InExclusiveBucket(s.Snapshot, s.SpecID, s.Bucket)
	return nil
}

func scopedCommitAvailable() bool { return true }
