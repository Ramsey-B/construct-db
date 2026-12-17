package lakerecords

import (
	"context"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func (a *CollectionAPI) StartQuerySnapshotPage(ctx context.Context, c jsonprofile.Collection, token string, q collectionapi.Query) (collectionapi.RecordPage, error) {
	s, err := a.loadQuerySnapshot(ctx, c, token)
	if err != nil {
		return collectionapi.RecordPage{}, err
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.RecordPage{}, err
	}
	if !collectionapi.SnapshotQueryCompatible(c.TenantID, s.Query, q) || (queryspec.RecordPageRequest{Limits: q.Limits}).Validate(q.Plan) != nil {
		return collectionapi.RecordPage{}, collectionapi.ErrInvalid
	}
	cat, err := a.snapshotQueryCatalog(ctx, s, q)
	if err != nil {
		return collectionapi.RecordPage{}, err
	}
	p, err := a.queryExecutor().ExecuteRecordPage(ctx, s.cut(a.reader), cat, q.Plan, queryspec.RecordPageRequest{Limits: q.Limits})
	if err != nil {
		return collectionapi.RecordPage{}, pageError(err)
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.RecordPage{}, err
	}
	out := publicRecordPage(p, s.Binding, q)
	out.CursorCollection, out.ExpiresAt, out.Snapshot = c.CollectionID, s.Until, snapshotReference(s)
	if p.HasMore {
		// Store the parent's public reference, not a new historical selection or TTL.
		metadata := *s.Metadata
		metadata.Reference = *out.Snapshot
		s.Metadata = &metadata
		child, e := a.saveRecordCursorWithParent(ctx, c, q, cat, s.Binding, s.cut(a.reader), &s)
		if e != nil {
			return collectionapi.RecordPage{}, e
		}
		if e = a.checkCursorAuthority(ctx, child); e != nil {
			return collectionapi.RecordPage{}, e
		}
		out.NextCursor = child.token(p.NextAfterID)
	}
	return out, nil
}

var _ collectionapi.SnapshotRecordPager = (*CollectionAPI)(nil)
