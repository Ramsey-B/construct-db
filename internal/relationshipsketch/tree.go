package relationshipsketch

import (
	"errors"
	"sync"
)

var (
	ErrGeneration = errors.New("stale relationship partition generation")
	ErrIncomplete = errors.New("relationship partition coverage incomplete or dirty")
)

// Tree maintains a fixed, caller-defined record partition layout for one field.
// Replacement rebuilds only the leaf-to-root path, never subtracts old samples.
// Empty replacement sketches remove a partition's old observations. Every leaf
// must be published, including empty ones, before Snapshot can succeed.
//
// This in-memory component does not prove that a native snapshot is complete or
// current. The storage adapter must bind generations to visibility receipts,
// invalidate on mutations, and fence publication against overlapping writes.
type Tree struct {
	mu                                  sync.RWMutex
	field                               Field
	capacity, partitions, base, pending int
	nodes                               []*Sketch
	required, published                 []uint64
}

// maxEntries bounds the worst-case retained hash entries for the entire tree,
// excluding transient O(capacity*log(partitions)) replacement workspace. It is
// an entry budget, not a byte or process-RSS guarantee. No storage is allocated
// proportional to the number of records or distinct values.
func NewTree(field Field, capacity, partitions, maxEntries int) (*Tree, error) {
	if _, err := New(field, capacity); err != nil {
		return nil, err
	}
	if partitions < 1 || partitions > 4096 || maxEntries < 1 || maxEntries > 1<<20 {
		return nil, ErrConfig
	}
	base := 1
	for base < partitions {
		base *= 2
	}
	if (2*base-1)*capacity > maxEntries {
		return nil, ErrConfig
	}
	t := &Tree{field: field, capacity: capacity, partitions: partitions, base: base, pending: partitions, nodes: make([]*Sketch, 2*base), required: make([]uint64, partitions), published: make([]uint64, partitions)}
	for i := 1; i < len(t.nodes); i++ {
		t.nodes[i], _ = New(field, capacity)
	}
	return t, nil
}

// Invalidate hides the old aggregate as soon as a new generation is required.
// Repeating the current invalidation is idempotent; older generations refuse.
func (t *Tree) Invalidate(partition int, generation uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if partition < 0 || partition >= t.partitions || generation == 0 {
		return ErrConfig
	}
	if generation < t.required[partition] {
		return ErrGeneration
	}
	if generation == t.required[partition] {
		return nil
	}
	if t.published[partition] != 0 && t.published[partition] == t.required[partition] {
		t.pending++
	}
	t.required[partition] = generation
	return nil
}

// Replace publishes one complete partition generation and returns the number
// of rebuilt nodes. Replays/older generations refuse. The input is cloned;
// subsequent caller mutation cannot change published evidence. On any error,
// no node or generation is changed.
func (t *Tree) Replace(partition int, generation uint64, snapshot *Sketch) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if partition < 0 || partition >= t.partitions || generation == 0 {
		return 0, ErrConfig
	}
	if snapshot == nil || snapshot.field != t.field || snapshot.capacity != t.capacity {
		return 0, ErrDomain
	}
	if generation < t.required[partition] || generation <= t.published[partition] {
		return 0, ErrGeneration
	}
	staged := map[int]*Sketch{t.base + partition: snapshot.clone()}
	for node := t.base + partition; node > 1; node /= 2 {
		parent, sibling := node/2, node^1
		combined, err := merge(staged[node], t.nodes[sibling])
		if err != nil {
			return 0, err
		}
		staged[parent] = combined
	}
	for node, sketch := range staged {
		t.nodes[node] = sketch
	}
	if t.published[partition] == 0 || t.published[partition] != t.required[partition] {
		t.pending--
	}
	t.required[partition], t.published[partition] = generation, generation
	return len(staged), nil
}

// Snapshot returns independent copies of both evidence and its generation
// manifest under the same lock. It refuses any missing/invalidated partition.
func (t *Tree) Snapshot() (*Sketch, []uint64, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.pending != 0 {
		return nil, nil, ErrIncomplete
	}
	return t.nodes[1].clone(), append([]uint64(nil), t.published...), nil
}
