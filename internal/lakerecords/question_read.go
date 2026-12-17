package lakerecords

import (
	"context"
	"errors"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

// Request-local, used sequentially by the question planner. The model sees
// only the existing bounded metadata. No DB connection or DuckDB checkout
// spans inference, and no catalog generations are treated as data pins.
type questionRead struct {
	api     *CollectionAPI
	tenant  string
	sources map[string]*QueryCut
	pins    []*QueryCut
}

func (a *CollectionAPI) NewQuestionRead(tenant string) collectionapi.QuestionRead {
	return &questionRead{api: a, tenant: tenant, sources: make(map[string]*QueryCut)}
}

func (q *questionRead) Pin(ctx context.Context, names []string) error {
	var missing []string
	for _, name := range names {
		if q.sources[name] == nil {
			missing = append(missing, name)
		}
	}
	// A draft may offer more alternatives than one executable graph.
	for len(missing) > 0 {
		n := min(len(missing), queryspec.MaxTreeCollections)
		cut, err := q.api.reader.Capture(ctx, q.tenant, missing[:n], nil)
		if err != nil {
			return apiError(err)
		}
		q.pins = append(q.pins, &cut)
		for _, name := range missing[:n] {
			q.sources[name] = &cut
		}
		missing = missing[n:]
	}
	return nil
}

func (q *questionRead) Close() error {
	var err error
	for _, cut := range q.pins {
		err = errors.Join(err, q.api.release(*cut))
	}
	q.pins = nil
	clear(q.sources)
	return err
}

// Only final query execution uses the planning pins. Metadata reads and
// authority checks continue to see current state. Fork the selected subset
// into its own pin so retained cursors can outlive the planning request.
func (a *CollectionAPI) captureExecution(ctx context.Context, tenant string, names []string, after []ReadAfter, verifyDuringExecution bool) (QueryCut, error) {
	read := collectionapi.CurrentQuestionRead(ctx)
	if read == nil {
		return a.reader.capture(ctx, tenant, names, after, verifyDuringExecution)
	}
	q, ok := read.(*questionRead)
	if !ok || q.api != a || q.tenant != tenant {
		return QueryCut{}, ErrQueryCut
	}
	for _, name := range names {
		parent := q.sources[name]
		if parent == nil || !time.Now().Before(parent.until) {
			return QueryCut{}, collectionapi.ErrCursorExpired
		}
	}
	return a.reader.captureFrom(ctx, tenant, names, after, verifyDuringExecution, q.sources)
}
