package lakemaintenance

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// registerOwnedFiles replaces only the explicitly owned files. Bootstrap is a
// one-time replacement of a legacy mixed-owner table. Retained payloads are never
// opened or copied. The immutable request is persisted by the caller before this
// operation; replay binds both the predecessor and the complete request.
func registerOwnedFiles(ctx context.Context, c Config, tbl *table.Table, storage iceberg.Properties, q BulkRegisterRequest, b *budget) (out BulkRegisterResult, err error) {
	if s := tbl.CurrentSnapshot(); s != nil {
		out.Before = s.SnapshotID
	}
	spec := tbl.Spec()
	if spec.NumFields() != 0 {
		return out, errors.New("owned replacement requires unpartitioned membership table")
	}
	replay, err := existingPageReplay(tbl.CurrentSnapshot(), q)
	if err != nil {
		return out, err
	}
	if !replay && out.Before != q.ExpectedSnapshot {
		return out, ErrConflict
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		return out, err
	}
	location, err := url.Parse(tbl.Location())
	if err != nil || location.Scheme != "s3" || location.Host == "" {
		return out, ErrConflict
	}
	for _, f := range q.Files {
		if err = checkExistingBulkFile(ctx, client, location, f); err != nil {
			return out, err
		}
		out.Paths = append(out.Paths, f.Source)
		out.Files++
		out.Rows += f.Rows
		out.Bytes += f.Bytes
		out.Reused++
	}
	if replay {
		out.After, out.Replay = out.Before, true
		return out, nil
	}
	fs, err := icebergio.LoadFS(ctx, storage, tbl.MetadataLocation())
	if err != nil {
		return out, err
	}
	// Check new file footers against accepted receipts; no old payload is read.
	for _, f := range q.Files {
		df, e := table.FileToDataFile(ctx, boundedIO{IO: fs, ctx: ctx, b: b, readOnly: true}, f.Source, tbl.Schema(), tbl.Spec(), 0, tbl.Properties())
		if e != nil {
			return out, e
		}
		if df.Count() != f.Rows || df.FileSizeBytes() != f.Bytes {
			return out, errors.New("owned file footer differs from accepted receipt")
		}
		if err = checkExistingBulkFile(ctx, client, location, f); err != nil {
			return out, err
		}
	}
	removed := append([]string(nil), q.Removed...)
	if q.Bootstrap && out.Before != 0 {
		tasks, e := tbl.Scan(table.WithSnapshotID(out.Before), table.WitMaxConcurrency(4)).PlanFiles(ctx)
		if e != nil {
			return out, e
		}
		seen := map[string]bool{}
		for _, task := range tasks {
			p := task.File.FilePath()
			if len(task.DeleteFiles) != 0 || seen[p] {
				return out, errors.New("legacy membership has deletes or duplicate files")
			}
			seen[p] = true
			removed = append(removed, p)
		}
	}
	tx := tbl.NewTransaction()
	if err = tx.AssertRefSnapshotID("main"); err != nil {
		return out, err
	}
	props := iceberg.Properties{bulkOperationProperty: q.Operation, existingPageProofProperty: existingPageProof(q)}
	if len(removed) == 0 {
		err = tx.AddFiles(ctx, out.Paths, props, false, table.WithAddFilesConcurrency(4))
	} else {
		err = tx.ReplaceDataFiles(ctx, removed, out.Paths, props)
	}
	if err != nil {
		return out, err
	}
	committed, err := tx.Commit(ctx)
	if err != nil {
		return out, fmt.Errorf("%w: %v", ErrUnknown, err)
	}
	if committed.CurrentSnapshot() == nil {
		return out, ErrUnknown
	}
	out.After = committed.CurrentSnapshot().SnapshotID
	return out, nil
}
