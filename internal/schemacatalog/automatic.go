package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"jsonstorage/internal/jsonprofile"
	"slices"
	"strings"
	"unicode/utf8"
)

// Host-owned identity domains, not caller/model instructions. Paths are literal
// object-member sequences, never SQL or dotted traversal. No wildcard grants.
type IdentityMember struct {
	Collection string     `json:"collection"`
	Path       []string   `json:"path"`
	Type       string     `json:"type"`
	ArrayPaths [][]string `json:"array_paths,omitempty"`
}
type IdentityScope struct {
	Tenant  string           `json:"tenant"`
	ID      string           `json:"id"`
	Members []IdentityMember `json:"members"`
}

func ValidateIdentityScopes(scopes []IdentityScope) error {
	if len(scopes) > 32 {
		return ErrSearch
	}
	seen := map[string]bool{}
	for _, s := range scopes {
		if !ValidMeaningID(s.ID) || seen[s.ID] || len(s.Members) < 2 || len(s.Members) > 64 || (jsonprofile.Collection{TenantID: s.Tenant, CollectionID: "scope"}).Validate() != nil {
			return ErrSearch
		}
		seen[s.ID] = true
		members := map[string]bool{}
		for _, m := range s.Members {
			if (jsonprofile.Collection{TenantID: "host", CollectionID: m.Collection}).Validate() != nil || (m.Type != "string" && m.Type != "integer") || len(m.Path) > 16 || m.Path == nil {
				return ErrSearch
			}
			if len(m.ArrayPaths) > 4 {
				return ErrSearch
			}
			paths := append([][]string{m.Path}, m.ArrayPaths...)
			for _, path := range paths {
				if path == nil || len(path) > 16 {
					return ErrSearch
				}
				for _, p := range path {
					if len(p) > 255 || !utf8.ValidString(p) || strings.ContainsRune(p, 0) {
						return ErrSearch
					}
				}
			}
			b, _ := json.Marshal(m)
			if members[string(b)] {
				return ErrSearch
			}
			members[string(b)] = true
		}
	}
	return nil
}
func MatchIdentityScope(scopes []IdentityScope, tenant string, d RelationDefinition, b []RelationBinding) (string, error) {
	if (d.KeyMode != "" && d.KeyMode != ElementTupleV1) || len(d.Pairs) != 1 || len(b) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil {
		return "", ErrField
	}
	if d.KeyMode == "" && (len(b[0].Left.ArrayPaths) > 0 || len(b[0].Right.ArrayPaths) > 0) {
		return "", ErrField
	}
	match := ""
	for _, s := range scopes {
		if s.Tenant != tenant {
			continue
		}
		l, r := false, false
		for _, m := range s.Members {
			if m.Collection == d.Left.Collection && m.Type == b[0].Left.Type && slices.Equal(m.Path, b[0].Left.Path) && slices.EqualFunc(m.ArrayPaths, b[0].Left.ArrayPaths, slices.Equal[[]string]) {
				l = true
			}
			if m.Collection == d.Right.Collection && m.Type == b[0].Right.Type && slices.Equal(m.Path, b[0].Right.Path) && slices.EqualFunc(m.ArrayPaths, b[0].Right.ArrayPaths, slices.Equal[[]string]) {
				r = true
			}
		}
		if l && r {
			if match != "" {
				return "", ErrConflict
			}
			match = s.ID
		}
	}
	if match == "" {
		return "", ErrField
	}
	return match, nil
}

type ValidationIdentity struct {
	KeyMode         string            `json:"key_mode,omitempty"`
	Tenant          string            `json:"tenant"`
	LeftCollection  string            `json:"left_collection"`
	RightCollection string            `json:"right_collection"`
	LeftSource      string            `json:"left_source"`
	RightSource     string            `json:"right_source"`
	Bindings        []RelationBinding `json:"bindings"`
}

// Sources and operator bindings are part of the identity; generation numbers
// and prose are not. The version includes evidence/executor semantics.
func (v ValidationIdentity) Encode() ([]byte, error) {
	if v.KeyMode != "" && v.KeyMode != ElementTupleV1 {
		return nil, ErrSearch
	}
	if v.Tenant == "" || v.LeftCollection == "" || v.RightCollection == "" || v.LeftCollection == v.RightCollection || v.LeftSource == "" || v.RightSource == "" || len(v.Bindings) < 1 || len(v.Bindings) > 4 {
		return nil, ErrSearch
	}
	b, e := json.Marshal(struct {
		Version  string
		Identity ValidationIdentity
	}{"exact-validation-cache-v2-noise", v})
	return b, e
}
func ValidationDigest(identity, evidence []byte) []byte {
	h := sha256.New()
	h.Write(identity)
	h.Write([]byte{0})
	h.Write(evidence)
	return h.Sum(nil)
}

type ValidationCache interface {
	LoadValidation(context.Context, ValidationIdentity) (ExactRelationshipEvidence, bool, error)
	SaveValidation(context.Context, ValidationIdentity, ExactRelationshipEvidence) error
}
type DeclarationFence interface {
	HasDeclaration(context.Context, string, string, string) (bool, error)
}
