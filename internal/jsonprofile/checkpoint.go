package jsonprofile

import (
	"bytes"
	"errors"
)

// Checkpoint binds immutable, validated evidence to its exact private encoding.
// It is process-local, not serializable authority or a cache of unrelated fields.
// Reusing it avoids decoding the same bytes at consecutive trusted Go boundaries.
type Checkpoint struct {
	wire     []byte
	evidence *Evidence
}

func (*Checkpoint) MarshalJSON() ([]byte, error) {
	return nil, errors.New("private process-local checkpoint: serialize Summary instead")
}

func DecodeCheckpoint(wire []byte) (*Checkpoint, error) {
	e, err := DecodeEvidence(wire)
	if err != nil {
		return nil, err
	}
	return &Checkpoint{wire: bytes.Clone(wire), evidence: e}, nil
}

func (e *Evidence) Checkpoint() (*Checkpoint, error) {
	wire, err := e.EncodePrivate()
	if err != nil {
		return nil, err
	}
	return &Checkpoint{wire: wire, evidence: e}, nil
}

// Bytes returns an independent copy: mutation cannot invalidate the binding.
func (c *Checkpoint) Bytes() []byte {
	if c == nil {
		return nil
	}
	return bytes.Clone(c.wire)
}

// Match never authenticates different bytes, even if their claimed source or
// checksum is the same. A zero-value or missing handle always misses.
func (c *Checkpoint) Match(wire []byte) (*Evidence, bool) {
	if c == nil || c.evidence == nil || len(c.wire) == 0 || !bytes.Equal(c.wire, wire) {
		return nil, false
	}
	return c.evidence, true
}

// Header copies only scalar coverage/source metadata, not all fields/sketches.
func (e *Evidence) Header() Summary { return e.p.header() }
