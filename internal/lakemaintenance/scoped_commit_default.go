//go:build !scopedcommit

package lakemaintenance

import (
	"context"
	"errors"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func scopePositionDeleteRewrite(context.Context, *table.Transaction, *BucketScope, []iceberg.DataFile, iceberg.DataFile, iceberg.Properties) error {
	return errors.New("position-delete rewrite requires scopedcommit build")
}

func scopeRewrite(*table.RewriteFiles, *BucketScope) error {
	return errors.New("scoped commit requires the qualified scopedcommit dependency build")
}

func scopedCommitAvailable() bool { return false }
