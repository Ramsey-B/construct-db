package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const existingPageProofProperty = "jsonstorage.bulk.existing-page-proof"

func validExistingFile(f BulkRegisterFile) bool {
	u, err := url.Parse(f.Source)
	return err == nil && u.Scheme == "s3" && u.Host != "" && u.User == nil && u.RawQuery == "" &&
		u.Fragment == "" && u.RawPath == "" && !u.ForceQuery && path.Clean(u.Path) == u.Path &&
		u.String() == f.Source && strings.HasSuffix(u.Path, ".parquet") &&
		!strings.ContainsAny(f.Source, "\\\x00\r\n") && len(f.Source) <= 4096 && f.ETag != ""
}

func existingPageProof(q BulkRegisterRequest) string {
	wire, _ := json.Marshal(q)
	h := sha256.Sum256(wire)
	return hex.EncodeToString(h[:])
}

// Replay is deliberately current-head only. A durable publisher must acknowledge
// this page before issuing the next. Reusing an operation with different files,
// predecessor or object identities never counts as a successful commit.
func existingPageReplay(s *table.Snapshot, q BulkRegisterRequest) (bool, error) {
	if s == nil || s.Summary == nil || s.Summary.Properties[bulkOperationProperty] != q.Operation {
		return false, nil
	}
	parent := int64(0)
	if s.ParentSnapshotID != nil {
		parent = *s.ParentSnapshotID
	}
	if s.Summary.Properties[existingPageProofProperty] != existingPageProof(q) || parent != q.ExpectedSnapshot {
		return false, ErrConflict
	}
	return true, nil
}

// Existing pages consume trusted accepted-worker descriptors. SHA256 binds that
// receipt; it is not recomputed by scanning payloads. ETag/version HEAD checks
// bind the footer to the worker's immutable object. Object keys must remain
// write-once for the lifetime of the Iceberg references, as on the export path.
// No object is copied and no existing table payload/manifest is scanned for
// duplicates: the publisher owns disjoint pages and the expected-head CAS.
func registerExistingPage(ctx context.Context, c Config, tbl *table.Table, storage iceberg.Properties, q BulkRegisterRequest, b *budget) (BulkRegisterResult, error) {
	var out BulkRegisterResult
	if s := tbl.CurrentSnapshot(); s != nil {
		out.Before = s.SnapshotID
	}
	spec := tbl.Spec()
	if spec.NumFields() != 0 {
		return out, errors.New("existing pages require an unpartitioned generation table")
	}
	replay, err := existingPageReplay(tbl.CurrentSnapshot(), q)
	if err != nil {
		return out, err
	}
	if !replay && out.Before != q.ExpectedSnapshot {
		return out, ErrConflict
	}
	for _, f := range q.Files {
		out.Paths = append(out.Paths, f.Source)
		out.Files++
		out.Rows += f.Rows
		out.Bytes += f.Bytes
		out.Reused++
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		return out, err
	}
	location, err := url.Parse(tbl.Location())
	if err != nil || location.Scheme != "s3" || location.Host == "" {
		return out, ErrConflict
	}
	check := func(f BulkRegisterFile) error { return checkExistingBulkFile(ctx, client, location, f) }

	// A committed page is not permission to accept a changed/missing object on
	// reply-loss recovery. Recheck the saved receipts, without rereading payloads
	// or old manifests, before acknowledging that same immutable page.
	if replay {
		for _, f := range q.Files {
			if err = check(f); err != nil {
				return out, err
			}
		}
		out.After, out.Replay = out.Before, true
		return out, nil
	}
	fs, err := icebergio.LoadFS(ctx, storage, tbl.MetadataLocation())
	if err != nil {
		return out, err
	}
	// Footer conversion is sequential and bounded independently of total files.
	bounded := boundedIO{IO: fs, ctx: ctx, b: b, readOnly: true}
	files := make([]iceberg.DataFile, 0, len(q.Files))
	for _, f := range q.Files {
		if err = check(f); err != nil {
			return out, err
		}
		df, e := table.FileToDataFile(ctx, bounded, f.Source, tbl.Schema(), tbl.Spec(), 0, tbl.Properties())
		if e != nil {
			return out, e
		}
		if df.Count() != f.Rows || df.FileSizeBytes() != f.Bytes {
			return out, errors.New("existing page footer differs from accepted receipt")
		}
		if err = check(f); err != nil {
			return out, err
		}
		files = append(files, df)
	}
	tx := tbl.NewTransaction()
	// The library otherwise refreshes/replays an append after a competing
	// commit. Rebase would invalidate our predecessor-bound retry identity.
	if err = tx.AssertRefSnapshotID("main"); err != nil {
		return out, err
	}
	// A page must not trigger an opportunistic rewrite of old manifests.
	if err = tx.SetProperties(iceberg.Properties{table.ManifestMergeEnabledKey: "false"}); err != nil {
		return out, err
	}
	if err = tx.AddDataFiles(ctx, files, iceberg.Properties{bulkOperationProperty: q.Operation, existingPageProofProperty: existingPageProof(q)}, table.WithoutDuplicateCheck()); err != nil {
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

func checkExistingBulkFile(ctx context.Context, client *s3.Client, location *url.URL, f BulkRegisterFile) error {
	u, _ := url.Parse(f.Source)
	if u.Host != location.Host {
		return errors.New("existing page object is outside the generation bucket")
	}
	h, e := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/")), IfMatch: aws.String(f.ETag)})
	if e != nil {
		return e
	}
	if aws.ToInt64(h.ContentLength) != f.Bytes || aws.ToString(h.ETag) != f.ETag || aws.ToString(h.VersionId) != f.VersionID {
		return errors.New("existing page object identity changed")
	}
	return nil
}
