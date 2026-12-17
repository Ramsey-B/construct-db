package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/json"
)

// Positive path-selection hints only, never evidence authorizing a result.
// Ready scalar/subtree plans recheck all coverage, identity and value proofs on
// every execution. Corruption after a hit must still reject, not return data.
// Fixed key storage; no documents, schemas or source rows survive a query here.
const maxProjectionHints = 64

type projectionHints struct {
	keys        [maxProjectionHints][32]byte
	count, next int
}

func projectionHintKey(tenant string, p projectionProbe) [32]byte {
	b, _ := json.Marshal(struct {
		Tenant        string
		Snapshot      TableSnapshot
		Columns       []scalarProjection
		ValidateTypes bool
	}{tenant, p.snapshot, p.columns, p.validateTypes})
	return sha256.Sum256(b)
}

func (h *projectionHints) coverage(ctx context.Context, tenant string, probes []projectionProbe, load func(projectionProbe) (bool, error)) (map[string]bool, error) {
	out := make(map[string]bool, len(probes))
	for _, p := range probes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := projectionHintKey(tenant, p)
		found := false
		for _, v := range h.keys[:h.count] {
			if v == key {
				found = true
				break
			}
		}
		if found {
			out[p.side] = true
			continue
		}
		ready, err := load(p)
		if err != nil {
			return nil, err
		}
		out[p.side] = ready
		if ready {
			h.keys[h.next] = key
			h.next = (h.next + 1) % maxProjectionHints
			if h.count < maxProjectionHints {
				h.count++
			}
		}
	}
	return out, nil
}
