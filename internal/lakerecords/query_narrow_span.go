package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
)

// This cursor is ONLY for disposable projection after full syntax validation.
// Coverage/type guards must pass on the same immutable source before matching
// can consume that projection. It is not a JSON validator. Skipping a value
// retains no object tree or copy of its bytes. Bounds checks fail closed if the
// caller violates that precondition. Keys still use encoding/json semantics.
type queryJSONSpans struct {
	raw []byte
	at  int
	ctx context.Context
}

func (s *queryJSONSpans) space() {
	for s.at < len(s.raw) {
		switch s.raw[s.at] {
		case ' ', '\t', '\r', '\n':
			s.at++
		default:
			return
		}
	}
}

func (s *queryJSONSpans) take(c byte) bool {
	s.space()
	if s.at >= len(s.raw) || s.raw[s.at] != c {
		return false
	}
	s.at++
	return true
}

func (s *queryJSONSpans) stringEnd() error {
	start := s.at
	s.at++ // opening quote
	for s.at < len(s.raw) {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		n := bytes.IndexByte(s.raw[s.at:], '"')
		if n < 0 {
			break
		}
		end := s.at + n
		back := end - 1
		for back > start && s.raw[back] == '\\' {
			back--
		}
		s.at = end + 1
		if (end-1-back)%2 == 0 {
			return nil
		}
	}
	return ErrQueryCoverage
}

// Brackets inside strings never change depth. Unselected containers are skipped
// iteratively, so their depth/width cannot grow the projection's object graph.
func (s *queryJSONSpans) skip() error {
	s.space()
	if s.at >= len(s.raw) {
		return ErrQueryCoverage
	}
	if s.raw[s.at] == '"' {
		return s.stringEnd()
	}
	if s.raw[s.at] != '{' && s.raw[s.at] != '[' {
		start := s.at
		for s.at < len(s.raw) {
			switch s.raw[s.at] {
			case ',', '}', ']', ' ', '\t', '\r', '\n':
				if s.at == start {
					return ErrQueryCoverage
				}
				return nil
			}
			s.at++
		}
		return nil
	}
	depth := 0
	for s.at < len(s.raw) {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		switch s.raw[s.at] {
		case '"':
			if err := s.stringEnd(); err != nil {
				return err
			}
			continue
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				s.at++
				return nil
			}
		}
		s.at++
	}
	return ErrQueryCoverage
}

func (m *queryMask) pruneContext(ctx context.Context, raw []byte) (json.RawMessage, error) {
	s := queryJSONSpans{raw: raw, ctx: ctx}
	out, err := s.project(m)
	if err != nil {
		return nil, err
	}
	s.space()
	if s.at != len(raw) {
		return nil, ErrQueryCoverage
	}
	return out, nil
}

func (s *queryJSONSpans) project(m *queryMask) (json.RawMessage, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	s.space()
	if s.at >= len(s.raw) {
		return nil, ErrQueryCoverage
	}
	start := s.at
	if m.keep || (s.raw[s.at] != '{' && s.raw[s.at] != '[') {
		if err := s.skip(); err != nil {
			return nil, err
		}
		return s.raw[start:s.at], nil
	}
	if s.take('{') {
		object := map[string]json.RawMessage{}
		if s.take('}') {
			return json.RawMessage(`{}`), nil
		}
		for {
			if err := s.ctx.Err(); err != nil {
				return nil, err
			}
			s.space()
			start := s.at
			if s.at >= len(s.raw) || s.raw[s.at] != '"' {
				return nil, ErrQueryCoverage
			}
			if err := s.stringEnd(); err != nil {
				return nil, err
			}
			var key string
			if err := json.Unmarshal(s.raw[start:s.at], &key); err != nil {
				return nil, err
			}
			if !s.take(':') {
				return nil, ErrQueryCoverage
			}
			if child := m.keys[key]; child != nil {
				value, err := s.project(child)
				if err != nil {
					return nil, err
				}
				object[key] = value // Same last-key-wins behavior as Unmarshal.
			} else if err := s.skip(); err != nil {
				return nil, err
			}
			if s.take('}') {
				return json.Marshal(object)
			}
			if !s.take(',') {
				return nil, ErrQueryCoverage
			}
		}
	}
	s.at++ // array opening
	array := []json.RawMessage{}
	if s.take(']') {
		return json.RawMessage(`[]`), nil
	}
	child := m.element
	if child == nil {
		child = &queryMask{}
	}
	for {
		value, err := s.project(child)
		if err != nil {
			return nil, err
		}
		array = append(array, value)
		if s.take(']') {
			return json.Marshal(array)
		}
		if !s.take(',') {
			return nil, ErrQueryCoverage
		}
	}
}
