package records

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const MaxDepth = 64
const MaxNodes = 100000

// CanonicalJSON rejects ambiguous objects and normalizes exact decimal numbers.
// Array order, null, and missing properties retain distinct meanings.
func CanonicalJSON(raw []byte) ([]byte, error) {
	if err := ValidateJSONText(raw); err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	nodes := 0
	v, err := decodeValue(d, 0, &nodes)
	if err != nil {
		return nil, err
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, fmt.Errorf("expected exactly one JSON value")
	}
	return json.Marshal(v)
}

// ValidateJSONText performs the byte-level validation that encoding/json does
// not preserve: invalid UTF-8 and unpaired escaped UTF-16 surrogates must fail
// rather than silently becoming replacement runes. Structural consumers still
// have to validate JSON grammar, duplicate keys, depth, node count and numbers.
func ValidateJSONText(raw []byte) error {
	if !utf8.Valid(raw) {
		return fmt.Errorf("JSON must be valid UTF-8")
	}
	if err := validateSurrogates(raw); err != nil {
		return err
	}
	return nil
}

// encoding/json replaces unpaired UTF-16 escapes with U+FFFD. Reject them so
// distinct submitted strings cannot silently acquire the same canonical hash.
func validateSurrogates(raw []byte) error {
	inside := false
	for i := 0; i < len(raw); i++ {
		if raw[i] == '"' {
			inside = !inside
			continue
		}
		if !inside || raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) || raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return fmt.Errorf("invalid Unicode escape")
		}
		v, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil {
			return fmt.Errorf("invalid Unicode escape")
		}
		i += 4
		if v >= 0xDC00 && v <= 0xDFFF {
			return fmt.Errorf("unpaired Unicode surrogate")
		}
		if v < 0xD800 || v > 0xDBFF {
			continue
		}
		if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
			return fmt.Errorf("unpaired Unicode surrogate")
		}
		low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
		if err != nil || low < 0xDC00 || low > 0xDFFF {
			return fmt.Errorf("unpaired Unicode surrogate")
		}
		i += 6
	}
	return nil
}

func decodeValue(d *json.Decoder, depth int, nodes *int) (any, error) {
	*nodes++
	if depth > MaxDepth || *nodes > MaxNodes {
		return nil, fmt.Errorf("JSON structure exceeds depth or node limit")
	}
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch v := t.(type) {
	case json.Delim:
		switch v {
		case '{':
			obj := map[string]any{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return nil, err
				}
				key, ok := k.(string)
				if !ok {
					return nil, fmt.Errorf("expected object key")
				}
				if _, exists := obj[key]; exists {
					return nil, fmt.Errorf("duplicate object key")
				}
				child, err := decodeValue(d, depth+1, nodes)
				if err != nil {
					return nil, err
				}
				obj[key] = child
			}
			end, err := d.Token()
			if err != nil || end != json.Delim('}') {
				return nil, fmt.Errorf("unclosed object")
			}
			return obj, nil
		case '[':
			arr := []any{}
			for d.More() {
				child, err := decodeValue(d, depth+1, nodes)
				if err != nil {
					return nil, err
				}
				arr = append(arr, child)
			}
			end, err := d.Token()
			if err != nil || end != json.Delim(']') {
				return nil, fmt.Errorf("unclosed array")
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("unexpected delimiter")
		}
	case json.Number:
		n, err := normalizeNumber(string(v))
		return json.Number(n), err
	default:
		return v, nil
	}
}

func normalizeNumber(s string) (string, error) {
	sign := ""
	if strings.HasPrefix(s, "-") {
		sign, s = "-", s[1:]
	}
	exp := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		var err error
		exp, err = strconv.Atoi(s[i+1:])
		if err != nil || exp < -10000 || exp > 10000 {
			return "", fmt.Errorf("numeric exponent exceeds supported range")
		}
		s = s[:i]
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		exp -= len(s) - i - 1
		s = s[:i] + s[i+1:]
	}
	s = strings.TrimLeft(s, "0")
	if s == "" {
		return "0", nil
	}
	for strings.HasSuffix(s, "0") {
		s = s[:len(s)-1]
		exp++
	}
	if exp == 0 {
		return sign + s, nil
	}
	return sign + s + "e" + strconv.Itoa(exp), nil
}
