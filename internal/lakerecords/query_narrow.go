package lakerecords

import (
	"context"
	"encoding/json"
	"sync"
)

// This is a disposable query projection, never the record returned to a caller
// or the input to source/type/coverage validation. Prune one document at a time
// before DuckDB vectorizes wide array containers. Numbers stay RawMessage, and
// every array occurrence and object/missing/null distinction is preserved.
type queryMask struct {
	keep    bool
	keys    map[string]*queryMask
	element *queryMask
}

func (m *queryMask) path(path []string) *queryMask {
	for _, key := range path {
		if m.keys == nil {
			m.keys = map[string]*queryMask{}
		}
		if m.keys[key] == nil {
			m.keys[key] = &queryMask{}
		}
		m = m.keys[key]
	}
	return m
}

func queryMaskFor(fields []QueryField) (*queryMask, error) {
	root := &queryMask{}
	for _, f := range fields {
		chain, err := arrayChain(f)
		if err != nil {
			return nil, err
		}
		n := root
		for _, path := range chain {
			n = n.path(path)
			if n.element == nil {
				n.element = &queryMask{}
			}
			n = n.element
		}
		n.path(f.Path).keep = true
	}
	return root, nil
}

func (m *queryMask) prune(raw json.RawMessage) (json.RawMessage, error) {
	return m.pruneContext(context.Background(), raw)
}

// One immutable mask is cached per engine function, not per record/tenant or
// query history. Parallel DuckDB chunks can safely share it. Different plans
// replace that entry; there is no unbounded prepared-function registry.
type queryMaskCache struct {
	mu   sync.Mutex
	spec string
	mask *queryMask
}

func (f *queryMaskCache) maskFor(spec string) (*queryMask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mask != nil && f.spec == spec {
		return f.mask, nil
	}
	var fields []QueryField
	if err := json.Unmarshal([]byte(spec), &fields); err != nil {
		return nil, err
	}
	mask, err := queryMaskFor(fields)
	if err != nil {
		return nil, err
	}
	f.spec, f.mask = spec, mask
	return mask, nil
}
