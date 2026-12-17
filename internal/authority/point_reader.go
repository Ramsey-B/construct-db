package authority

import "context"

// GuardedReader is implemented by ReaderClient, ReaderPool and RemoteReader. Private methods
// prevent callers from substituting an unregistered raw-database transport.
type GuardedReader interface {
	guardedQuery(context.Context, string, ReaderQuery) (ReaderQueryResult, error)
	readerStore() *Store
}

func (c *ReaderClient) readerStore() *Store {
	if c == nil || c.guard == nil {
		return nil
	}
	return c.guard.s
}
func (c *ReaderClient) guardedQuery(ctx context.Context, tenant string, q ReaderQuery) (ReaderQueryResult, error) {
	return c.Query(ctx, tenant, q)
}
func (p *ReaderPool) readerStore() *Store {
	if p == nil || p.guard == nil {
		return nil
	}
	return p.guard.s
}
func (p *ReaderPool) guardedQuery(ctx context.Context, tenant string, q ReaderQuery) (ReaderQueryResult, error) {
	return p.Query(ctx, tenant, q)
}

// Read matches the authoritative head to a current lake revision through a
// registered, supervised reader. Resident heads use PostgreSQL only. Replacement
// races retry at most three times; an unchanged missing revision fails closed.
// Old head publication snapshots are not permanent historical-reader leases.
func Read(ctx context.Context, s *Store, reader GuardedReader, tenant, id string) (Head, error) {
	if s == nil || reader == nil || reader.readerStore() != s || !validID(tenant) || !validID(id) {
		return Head{}, ErrInvalid
	}
	return readHead(ctx, s, tenant, id, func(h Head) (ReaderPointResult, error) {
		out, err := reader.guardedQuery(ctx, tenant, ReaderQuery{Point: &ReaderPointQuery{ID: id, Revision: h.Revision}})
		if err != nil {
			return ReaderPointResult{}, err
		}
		if out.Point == nil {
			return ReaderPointResult{}, ErrReaderProtocol
		}
		return *out.Point, nil
	})
}

// readPoint uses the session's pinned snapshot for both preflight and fetch.
// Count/byte preflight bounds Go payload allocation, not native scan I/O or RSS.
func (q *QuerySession) readPoint(point ReaderPointQuery) (ReaderPointResult, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.start(); err != nil {
		return ReaderPointResult{}, err
	}
	const selection = ` FROM lake.current_records WHERE tenant=? AND id=? AND revision=?`
	args := []any{q.tenant, point.ID, point.Revision}
	var count, size int64
	var invalid bool
	err := q.tx.QueryRowContext(q.ctx, `SELECT count(*),coalesce(sum(octet_length(encode(data))+octet_length(encode(metadata))+octet_length(encode(hash))),0),coalesce(bool_or(deleted OR deleted IS NULL OR data IS NULL OR metadata IS NULL OR hash IS NULL),false)`+selection, args...).Scan(&count, &size, &invalid)
	if err != nil {
		return ReaderPointResult{}, err
	}
	if count > 1 || invalid || size < 0 {
		return ReaderPointResult{}, ErrInvariant
	}
	if size > int64(q.budget.RawBytes) || size > int64(q.budget.WorkBytes) {
		return ReaderPointResult{}, ErrQueryBudget
	}
	q.usage.Records += int(count)
	q.usage.RawBytes += int(size)
	q.usage.WorkBytes += int(size)
	if err = q.check(); err != nil {
		return ReaderPointResult{}, err
	}
	out := ReaderPointResult{Found: count == 1}
	if out.Found {
		err = q.tx.QueryRowContext(q.ctx, `SELECT data,hash,metadata`+selection, args...).Scan(&out.Data, &out.Hash, &out.Metadata)
		if err != nil {
			return ReaderPointResult{}, err
		}
	}
	if err = q.result(out); err != nil {
		return ReaderPointResult{}, err
	}
	return out, nil
}
