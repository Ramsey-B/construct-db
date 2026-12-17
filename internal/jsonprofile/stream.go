package jsonprofile

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"
)

// DocumentTokens alternates tokens and container lookahead like json.Decoder.
// UninspectedScalar identifies a value whose full spelling exceeded the
// lexical buffer. Consumers must give it explicit incomplete-value semantics.
type DocumentTokens interface {
	More() bool
	Token() (json.Token, error)
}

// These tokens preserve observed type without retaining a large scalar.
type UninspectedScalar uint8

const (
	UninspectedString UninspectedScalar = iota
	UninspectedNumber
)

const (
	streamArrayFirst byte = iota
	streamArrayValue
	streamArrayNext
	streamObjectFirst
	streamObjectKey
	streamObjectColon
	streamObjectValue
	streamObjectNext
)

var errStreamJSON = errors.New("invalid streamed JSON")

// jsonStream accepts one JSON value. Lexical storage is bounded by the largest
// key or scalar the profiler might use, even when a single token spans gigabytes.
type jsonStream struct {
	ctx         context.Context
	input       *bufio.Reader
	stack       []byte
	started     bool
	token       []byte
	tokenLimit  int
	overflow    bool
	scalarLimit int
	admission   bool
}

func newJSONStream(ctx context.Context, input io.Reader, limits Limits) *jsonStream {
	scalarLimit := max(limits.ScalarBytes, ExampleBytes, StringRangeBytes)
	// An ASCII byte can be represented by six bytes in a Unicode escape.
	// Retain enough encoded input to avoid discarding short escaped values.
	return &jsonStream{ctx: ctx, input: bufio.NewReaderSize(input, 64<<10),
		tokenLimit: 6*max(scalarLimit, limits.PathBytes) + 2, scalarLimit: scalarLimit}
}

// StreamTokens validates JSON syntax and Unicode incrementally. Consumers must
// walk containers with their own depth, path, and duplicate-key budgets, and
// check for EOF before committing any derived evidence.
func StreamTokens(ctx context.Context, input io.Reader) DocumentTokens {
	limits := DefaultLimits()
	limits.ScalarBytes = 4096
	return newJSONStream(ctx, input, limits)
}

// ValidateReader consumes one complete raw JSON value with bounded token
// storage. It accepts the same raw Unicode escapes as json.Valid combined
// with utf8.Valid. Profiling separately refuses lossy surrogate decoding and
// duplicate keys.
func ValidateReader(ctx context.Context, input io.Reader) error {
	s := &jsonStream{ctx: ctx, input: bufio.NewReaderSize(input, 64<<10), admission: true}
	for {
		if _, err := s.Token(); err != nil {
			if err == io.EOF && s.started && len(s.stack) == 0 {
				return nil
			}
			return err
		}
	}
}

func (s *jsonStream) peek() (byte, error) {
	if s.input.Buffered() == 0 {
		if err := s.ctx.Err(); err != nil {
			return 0, err
		}
	}
	b, err := s.input.Peek(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (s *jsonStream) read() (byte, error) {
	if s.input.Buffered() == 0 {
		if err := s.ctx.Err(); err != nil {
			return 0, err
		}
	}
	return s.input.ReadByte()
}

func (s *jsonStream) space() (byte, error) {
	for {
		b, err := s.peek()
		if err != nil || (b != ' ' && b != '\t' && b != '\r' && b != '\n') {
			return b, err
		}
		_, _ = s.read()
	}
}

func (s *jsonStream) More() bool {
	b, err := s.space()
	return err == nil && b != ']' && b != '}'
}

func (s *jsonStream) Token() (json.Token, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	for {
		b, err := s.space()
		if err != nil {
			if errors.Is(err, io.EOF) && (!s.started || len(s.stack) != 0) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		if len(s.stack) == 0 {
			if s.started {
				return nil, errStreamJSON
			}
			s.started = true
			token, err := s.value(b)
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return token, err
		}
		i := len(s.stack) - 1
		switch s.stack[i] {
		case streamObjectFirst, streamObjectKey:
			if b == '}' && s.stack[i] == streamObjectFirst {
				return s.close(b)
			}
			if b != '"' {
				return nil, errStreamJSON
			}
			s.stack[i] = streamObjectColon
			return s.stringToken()
		case streamObjectColon:
			if b != ':' {
				return nil, errStreamJSON
			}
			_, _ = s.read()
			s.stack[i] = streamObjectValue
		case streamObjectValue:
			s.stack[i] = streamObjectNext
			return s.value(b)
		case streamArrayFirst, streamArrayValue:
			if b == ']' && s.stack[i] == streamArrayFirst {
				return s.close(b)
			}
			s.stack[i] = streamArrayNext
			return s.value(b)
		case streamObjectNext, streamArrayNext:
			object := s.stack[i] == streamObjectNext
			if (object && b == '}') || (!object && b == ']') {
				return s.close(b)
			}
			if b != ',' {
				return nil, errStreamJSON
			}
			_, _ = s.read()
			s.stack[i] = streamArrayValue
			if object {
				s.stack[i] = streamObjectKey
			}
		}
	}
}

func (s *jsonStream) close(b byte) (json.Token, error) {
	_, _ = s.read()
	s.stack = s.stack[:len(s.stack)-1]
	return json.Delim(b), nil
}

func (s *jsonStream) value(b byte) (json.Token, error) {
	switch b {
	case '{', '[':
		// Keep raw admission consistent with encoding/json's nesting bound.
		if len(s.stack) == 10000 {
			return nil, errStreamJSON
		}
		_, _ = s.read()
		state := streamArrayFirst
		if b == '{' {
			state = streamObjectFirst
		}
		s.stack = append(s.stack, state)
		return json.Delim(b), nil
	case '"':
		return s.stringToken()
	case 'n':
		return nil, s.word("null")
	case 't':
		return true, s.word("true")
	case 'f':
		return false, s.word("false")
	default:
		return s.number()
	}
}

func (s *jsonStream) word(word string) error {
	for i := range word {
		b, err := s.read()
		if err != nil {
			return err
		}
		if b != word[i] {
			return errStreamJSON
		}
	}
	return nil
}

func (s *jsonStream) keep(b byte) {
	if len(s.token) < s.tokenLimit {
		s.token = append(s.token, b)
	} else {
		s.overflow = true
	}
}

func (s *jsonStream) readTokenByte() (byte, error) {
	b, err := s.read()
	if err == nil {
		s.keep(b)
	}
	return b, err
}

func (s *jsonStream) stringToken() (json.Token, error) {
	s.token, s.overflow = s.token[:0], false
	_, _ = s.readTokenByte()
	for {
		b, err := s.readTokenByte()
		if err != nil {
			return nil, err
		}
		switch {
		case b == '"':
			if s.overflow {
				return UninspectedString, nil
			}
			var value string
			if err = json.Unmarshal(s.token, &value); err != nil {
				return nil, err
			}
			return value, nil
		case b == '\\':
			if err = s.escape(); err != nil {
				return nil, err
			}
		case b < 0x20:
			return nil, errStreamJSON
		case b >= utf8.RuneSelf:
			if err = s.rune(b); err != nil {
				return nil, err
			}
		}
	}
}

func (s *jsonStream) rune(first byte) error {
	var encoded [utf8.UTFMax]byte
	encoded[0] = first
	n := 1
	for !utf8.FullRune(encoded[:n]) && n < len(encoded) {
		b, err := s.readTokenByte()
		if err != nil {
			return err
		}
		encoded[n] = b
		n++
	}
	if _, size := utf8.DecodeRune(encoded[:n]); size == 1 {
		return issue("invalid_utf8")
	}
	return nil
}

func (s *jsonStream) hexEscape() (uint64, error) {
	var hex [4]byte
	for i := range hex {
		b, err := s.readTokenByte()
		if err != nil {
			return 0, err
		}
		hex[i] = b
	}
	v, err := strconv.ParseUint(string(hex[:]), 16, 16)
	if err != nil {
		return 0, errStreamJSON
	}
	return v, nil
}

func (s *jsonStream) escape() error {
	b, err := s.readTokenByte()
	if err != nil {
		return err
	}
	switch b {
	case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		return nil
	case 'u':
		v, err := s.hexEscape()
		if err != nil {
			return err
		}
		if s.admission || v < 0xd800 || v > 0xdfff {
			return nil
		}
		if v <= 0xdbff {
			slash, err := s.readTokenByte()
			if err != nil {
				return err
			}
			if slash == '\\' {
				u, err := s.readTokenByte()
				if err != nil {
					return err
				}
				if u == 'u' {
					low, err := s.hexEscape()
					if err != nil {
						return err
					}
					if low >= 0xdc00 && low <= 0xdfff {
						return nil
					}
				}
			}
		}
		return issue("invalid_unicode_escape")
	}
	return errStreamJSON
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

func (s *jsonStream) digits() (byte, error) {
	b, err := s.peek()
	for err == nil && isDigit(b) {
		_, _ = s.readTokenByte()
		b, err = s.peek()
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return b, err
}

func (s *jsonStream) number() (json.Token, error) {
	s.token, s.overflow = s.token[:0], false
	b, err := s.peek()
	if err == nil && b == '-' {
		_, _ = s.readTokenByte()
		b, err = s.peek()
	}
	if err != nil {
		return nil, err
	}
	if !isDigit(b) {
		return nil, errStreamJSON
	}
	if b == '0' {
		_, _ = s.readTokenByte()
		b, err = s.peek()
		if errors.Is(err, io.EOF) {
			err = nil
		}
		if isDigit(b) {
			return nil, errStreamJSON
		}
	} else {
		b, err = s.digits()
	}
	if err == nil && b == '.' {
		_, _ = s.readTokenByte()
		b, err = s.peek()
		if err == nil && !isDigit(b) {
			return nil, errStreamJSON
		}
		if err == nil {
			b, err = s.digits()
		}
	}
	if err == nil && (b == 'e' || b == 'E') {
		_, _ = s.readTokenByte()
		b, err = s.peek()
		if err == nil && (b == '+' || b == '-') {
			_, _ = s.readTokenByte()
			b, err = s.peek()
		}
		if err == nil && !isDigit(b) {
			return nil, errStreamJSON
		}
		if err == nil {
			_, err = s.digits()
		}
	}
	if err != nil {
		return nil, err
	}
	if s.overflow || len(s.token) > s.scalarLimit {
		return UninspectedNumber, nil
	}
	return json.Number(string(s.token)), nil
}
