package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type rangeStatsReceipt struct {
	Root  string
	UUID  string
	Files []CleanupObjectVersion
}

// Statistics are private reducer inputs, never part of a published reader
// cut. Only the previous valid checkpoint can donate an exact version.
func obsoleteRangeStats(head TableSnapshot, old, next digestManifest) rangeStatsReceipt {
	r := rangeStatsReceipt{Root: strings.TrimRight(head.registrationLocation, "/"), UUID: head.TableUUID}
	if r.Root == "" || old.Cuts[1].TableUUID != r.UUID || next.Cuts[1].TableUUID != r.UUID {
		return r
	}
	current := map[string]bool{}
	for _, c := range next.Collections {
		current[c.Stats.Source] = true
	}
	for name, c := range old.Collections {
		f := c.Stats
		if current[f.Source] || f.VersionID == "" || f.VersionID == "null" || !countSummaryHexDigest(f.Digest) {
			continue
		}
		if f.Source != r.Root+"/digest-stats/"+hashString(name)+"/stats/"+f.Digest+".parquet" {
			continue
		}
		r.Files = append(r.Files, CleanupObjectVersion{Path: f.Source, VersionID: f.VersionID})
		if len(r.Files) == maxCleanupObjectBinding {
			break
		}
	}
	return r
}

// Persist the retired receipts atomically with the new three-table vector.
// A source conflict after checkpointing can safely reuse that entire vector.
func (w *CountSummaryProjectionWorker) checkpointRanges(ctx context.Context, work membershipProjectionWork, head TableSnapshot, old, next digestManifest) error {
	a := w.admission
	if w.rangeCleanup != nil {
		r := obsoleteRangeStats(head, old, next)
		if len(r.Files) > 0 {
			op, err := a.saveRangeOperation(ctx, work, "stats", r, &next)
			if err != nil {
				return err
			}
			return w.finishRangeStats(ctx, work, op)
		}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.rangeOwner(ctx, tx, work); err != nil {
		return err
	}
	if err = a.writeRangeCheckpoint(ctx, tx, work, next); err != nil {
		return err
	}
	return tx.Commit()
}

type rangeStatsDeleter interface {
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

func (w *CountSummaryProjectionWorker) finishRangeStats(ctx context.Context, work membershipProjectionWork, op rangeOperation) error {
	var r rangeStatsReceipt
	if json.Unmarshal(op.payload, &r) != nil || len(r.Files) == 0 || len(r.Files) > maxCleanupObjectBinding || op.cursor < 0 || op.cursor > len(r.Files) {
		return ErrEvidence
	}
	a := w.admission
	p := a.store.projectionPublisher
	client, ok := p.client.(rangeStatsDeleter)
	if !ok {
		return ErrEvidence
	}
	_, fields, err := countSummaryProjectionTables(a.namespace, work.Tenant)
	if err != nil {
		return err
	}
	head, err := w.lake.load(ctx, fields)
	if err != nil {
		return err
	}
	if head.TableUUID != r.UUID || strings.TrimRight(head.registrationLocation, "/") != r.Root {
		return ErrEvidence
	}
	for i := op.cursor; i < len(r.Files); i++ {
		f := r.Files[i]
		key, e := p.key(f.Path)
		if e != nil || f.VersionID == "" || f.VersionID == "null" || !strings.HasPrefix(f.Path, r.Root+"/digest-stats/") || !strings.HasSuffix(f.Path, ".parquet") {
			return ErrEvidence
		}
		_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &p.bucket, Key: &key, VersionId: &f.VersionID})
		if err != nil {
			return err
		}
		_, err = p.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &p.bucket, Key: &key, VersionId: &f.VersionID})
		var api smithy.APIError
		if !errors.As(err, &api) || (api.ErrorCode() != "NotFound" && api.ErrorCode() != "NoSuchVersion" && api.ErrorCode() != "NoSuchKey") {
			return errors.Join(ErrEvidence, err)
		}
		if (i+1)%maxDeleteBatch == 0 {
			if err = a.advanceRangeOperation(ctx, work, &op, "stats", i+1); err != nil {
				return err
			}
		}
	}
	return a.advanceRangeOperation(ctx, work, &op, "", 0)
}
