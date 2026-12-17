package jsonprofile

// Bounded KMV candidate evidence, not an exact query engine or a persistent
// format compatible with Apache DataSketches. Algorithm reference:
// https://datasketches.apache.org/docs/Theta/KMVupdateVkth.html
import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"math"
)

type maxHashes []uint64

func (h maxHashes) Len() int           { return len(h) }
func (h maxHashes) Less(i, j int) bool { return h[i] > h[j] }
func (h maxHashes) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *maxHashes) Push(x any)        { *h = append(*h, x.(uint64)) }
func (h *maxHashes) Pop() any          { old := *h; x := old[len(old)-1]; *h = old[:len(old)-1]; return x }

type sketch struct {
	k       int
	values  maxHashes
	seen    map[uint64]bool
	sampled bool
}

func newSketch(k int) sketch { return sketch{k: k, seen: map[uint64]bool{}} }
func hashScalar(kind, value string) uint64 {
	h := sha256.Sum256([]byte(kind + "\x00" + value))
	return binary.BigEndian.Uint64(h[:8])
}

func (s *sketch) add(value uint64) {
	if s.seen[value] {
		return
	}
	if len(s.values) < s.k {
		heap.Push(&s.values, value)
		s.seen[value] = true
		return
	}
	s.sampled = true
	if value >= s.values[0] {
		return
	}
	delete(s.seen, s.values[0])
	s.values[0] = value
	s.seen[value] = true
	heap.Fix(&s.values, 0)
}

func (s *sketch) merge(other *sketch) {
	for _, v := range other.values {
		s.add(v)
	}
	s.sampled = s.sampled || other.sampled
}

func (s *sketch) estimate() float64 {
	if !s.sampled {
		return float64(len(s.values))
	}
	threshold := (float64(s.values[0]) + 1) / math.Exp2(64)
	return math.Max(float64(len(s.values)), float64(s.k-1)/threshold)
}
