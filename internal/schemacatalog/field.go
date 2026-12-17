package schemacatalog

import (
	"encoding/json"
	"strings"
)

// Reference preserves literal object keys and element scopes. ArrayPaths are
// relative to the previous element; Path is relative to the final element.
// No SQL, engine JSONPath syntax or physical addresses cross this interface.
type Reference struct {
	Path       []string   `json:"path"`
	ArrayPaths [][]string `json:"array_paths"`
	Type       string     `json:"type"`
}

// ParseProfilePath decodes structure only. It confers no schema freshness, type,
// coverage or query authority; those remain the caller's separate obligations.
func ParseProfilePath(path string) (Reference, error) { return parsePath(path) }

func (g Generation) Resolve(id string) (Reference, error) {
	if err := g.Require(g.Profile.Source); err != nil {
		return Reference{}, err
	}
	for _, f := range g.Profile.Fields {
		if f.ID != id {
			continue
		}
		kind := ""
		for typ, count := range f.Types {
			if count == 0 || typ == "null" {
				continue
			}
			if kind != "" || (typ != "string" && typ != "boolean" && typ != "number") {
				return Reference{}, ErrField
			}
			kind = typ
		}
		if kind == "number" {
			if !f.ExactInt64() {
				return Reference{}, ErrField
			}
			kind = "integer"
		}
		if kind == "" {
			return Reference{}, ErrField
		}
		ref, err := parsePath(f.Path)
		if err != nil {
			return Reference{}, err
		}
		ref.Type = kind
		return ref, nil
	}
	return Reference{}, ErrField
}

// Decode the profiler's bracket-quoted path grammar, not dotted paths. A key
// containing [], dots, slashes, quotes or numeric text remains one object key.
func parsePath(path string) (Reference, error) {
	ref := Reference{Path: []string{}}
	if !strings.HasPrefix(path, "$") {
		return ref, ErrField
	}
	path = path[1:]
	for path != "" {
		if strings.HasPrefix(path, "[]") {
			ref.ArrayPaths = append(ref.ArrayPaths, ref.Path)
			ref.Path = []string{}
			path = path[2:]
			continue
		}
		if !strings.HasPrefix(path, "[\"") {
			return Reference{}, ErrField
		}
		decoder := json.NewDecoder(strings.NewReader(path[1:]))
		var key string
		if decoder.Decode(&key) != nil {
			return Reference{}, ErrField
		}
		n := 1 + int(decoder.InputOffset())
		if n >= len(path) || path[n] != ']' {
			return Reference{}, ErrField
		}
		ref.Path = append(ref.Path, key)
		path = path[n+1:]
	}
	return ref, nil
}
