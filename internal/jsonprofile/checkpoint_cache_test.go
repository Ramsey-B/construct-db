package jsonprofile

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"sync"
	"testing"
)

func TestCheckpointCacheBoundsAndBinding(t *testing.T) {
	handles := make([]*Checkpoint, 4)
	for i := range handles {
		e := rangeEvidence(t, FieldRange{}, rangeSource, DefaultLimits(), fmt.Sprintf(`{"n":%d}`, i))
		var err error
		handles[i], err = e.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
	}
	size := len(handles[0].Bytes())
	c := NewCheckpointCache(2, 2*size)
	wire := handles[0].Bytes()
	c.Remember(wire, handles[0])
	h, err := c.Decode(wire)
	if err != nil || h != handles[0] {
		t.Fatal("exact encoding missed", err)
	}
	wire[0] = 'x'
	if _, err = c.Decode(wire); err == nil {
		t.Fatal("corruption accepted")
	}
	c.Remember(handles[1].Bytes(), handles[0])
	if c.lru.Len() != 1 {
		t.Fatal("unbound handle cached")
	}
	// Even a colliding/misindexed cache entry cannot bypass byte equality.
	key := sha256.Sum256(handles[1].Bytes())
	c.byHash[key] = c.lru.Front()
	h, err = c.Decode(handles[1].Bytes())
	if err != nil || h == handles[0] {
		t.Fatal("hash alone authenticated evidence", err)
	}
	// Use a fresh cache after deliberate internal-map corruption.
	c = NewCheckpointCache(2, 2*size)
	for _, handle := range handles {
		c.Remember(handle.Bytes(), handle)
		if c.used > c.bytes || c.lru.Len() > 2 || len(c.byHash) != c.lru.Len() {
			t.Fatal("cache unbounded")
		}
	}
	if _, ok := c.byHash[sha256.Sum256(handles[0].Bytes())]; ok {
		t.Fatal("old entry retained")
	}
	byteBound := NewCheckpointCache(10, size)
	for _, handle := range handles {
		byteBound.Remember(handle.Bytes(), handle)
		if stats := byteBound.Stats(); stats.EncodedBytes > size || stats.Entries > 1 {
			t.Fatal("byte bound did not evict", stats)
		}
	}
	lru := NewCheckpointCache(2, 4*size)
	lru.Remember(handles[0].Bytes(), handles[0])
	lru.Remember(handles[1].Bytes(), handles[1])
	if _, err := lru.Decode(handles[0].Bytes()); err != nil {
		t.Fatal(err)
	}
	lru.Remember(handles[2].Bytes(), handles[2])
	if lru.byHash[sha256.Sum256(handles[0].Bytes())] == nil || lru.byHash[sha256.Sum256(handles[1].Bytes())] != nil || lru.Stats().Hits != 1 {
		t.Fatal("LRU touch/stats incorrect")
	}
	for _, small := range []*CheckpointCache{nil, NewCheckpointCache(0, size), NewCheckpointCache(2, 1)} {
		h, err = small.Decode(handles[0].Bytes())
		if err != nil || !bytes.Equal(h.Bytes(), handles[0].Bytes()) {
			t.Fatal("miss changed evidence", err)
		}
		if small != nil && small.lru.Len() != 0 {
			t.Fatal("oversized/disabled retained evidence")
		}
	}
	var wg sync.WaitGroup
	for n := 0; n < 8; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 12; n++ {
				wire := handles[n%len(handles)].Bytes()
				h, err := c.Decode(wire)
				if err != nil {
					t.Error(err)
					return
				}
				copy := h.Bytes()
				copy[0] = 'x'
				if _, ok := h.Match(wire); !ok {
					t.Error("mutable output changed cache")
				}
			}
		}()
	}
	wg.Wait()
	if c.used > c.bytes || c.lru.Len() > 2 {
		t.Fatal("concurrent bounds")
	}
}
