package schemacatalog

import (
	"context"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// Caller context is untrusted prose, not an instruction or type override.
// An empty collection set is tenant-wide; multiple names are an explicit subset.
// Field scope requires exactly one collection. Precedence is specificity only;
// conflicting notes at equal specificity are retained, not silently combined.
type DescriptionScope struct {
	Collections  []string `json:"collections"`
	Field        string   `json:"field,omitempty"`
	Relationship string   `json:"relationship,omitempty"`
}

func (s DescriptionScope) Specificity() int {
	if s.Field != "" {
		return 3
	}
	if len(s.Collections) == 1 {
		return 2
	}
	if len(s.Collections) > 1 {
		return 1
	}
	return 0
}

type Description struct {
	ID         string                          `json:"id"`
	Revision   int64                           `json:"revision"`
	Scope      DescriptionScope                `json:"scope"`
	Text       string                          `json:"text"`
	Aliases    []string                        `json:"aliases,omitempty"`
	Generated  bool                            `json:"generated,omitempty"`
	Provenance *GeneratedDescriptionProvenance `json:"provenance,omitempty"`
	Deleted    bool                            `json:"deleted"`
	Actor      string                          `json:"actor"`
	UpdatedAt  time.Time                       `json:"updated_at"`
}

type GeneratedDescriptionProvenance struct {
	Model             string `json:"model"`
	PromptRevision    string `json:"prompt_revision"`
	InputRevision     string `json:"input_revision"`
	SamplesAuthorized bool   `json:"samples_authorized"`
	SampleDigest      string `json:"sample_digest,omitempty"`
}

type GeneratedDescriptionStore interface {
	SaveGeneratedDescription(context.Context, string, int64, Description) (Description, error)
}
type DescriptionWrite struct {
	ExpectedRevision int64            `json:"expected_revision"`
	Scope            DescriptionScope `json:"scope"`
	Text             string           `json:"text"`
}
type DescriptionSearch struct {
	Text          string `json:"text,omitempty"`
	Revision      int64  `json:"revision,omitempty"` // zero captures current; positive pins the description catalog
	Collection    string `json:"collection"`
	Field         string `json:"field,omitempty"`
	IncludeFields bool   `json:"include_fields,omitempty"` // all field notes within this collection; incompatible with Field
	AfterID       string `json:"after_id,omitempty"`
	Limit         int    `json:"limit"`
}
type DescriptionPage struct {
	Revision     int64         `json:"revision"`
	Descriptions []Description `json:"descriptions"`
	NextID       string        `json:"next_id,omitempty"`
}

// DescriptionVersionReader fences additions as well as edits/deletions while
// consumers traverse a bounded subset of the tenant/namespace's descriptions.
type DescriptionVersionReader interface {
	DescriptionRevision(context.Context, string) (int64, error)
}

// Optional bounded literal-OR retrieval, not semantic ranking. Normal scope,
// revision, ordering and continuation rules apply to the union of all matches.
// Unsupported repositories must not silently ignore the terms.
type DescriptionTermReader interface {
	SearchDescriptionTerms(context.Context, string, DescriptionSearch, []string) (DescriptionPage, error)
}

func ValidDescriptionTerms(terms []string) bool {
	if len(terms) == 0 || len(terms) > 32 {
		return false
	}
	for _, term := range terms {
		if !validText(term, 128) || utf8.RuneCountInString(term) < 3 || strings.TrimSpace(term) != term {
			return false
		}
	}
	return true
}

type RelationEndpoint struct {
	Collection string `json:"collection"`
	Generation int64  `json:"generation"`
}
type RelationPair struct {
	Left           string        `json:"left,omitempty"`
	Right          string        `json:"right,omitempty"`
	Type           string        `json:"type"`
	LeftTransform  *KeyTransform `json:"left_transform,omitempty"`
	RightTransform *KeyTransform `json:"right_transform,omitempty"`
}
type RelationDefinition struct {
	KeyMode     string           `json:"key_mode,omitempty"`
	Left        RelationEndpoint `json:"left"`
	Right       RelationEndpoint `json:"right"`
	Pairs       []RelationPair   `json:"pairs"`
	Description string           `json:"description,omitempty"`
}
type RelationWrite struct {
	ExpectedRevision int64              `json:"expected_revision"`
	Definition       RelationDefinition `json:"definition"`
}
type RevisionRequest struct {
	ExpectedRevision int64 `json:"expected_revision"`
}
type RelationBinding struct {
	Left           Reference     `json:"left"`
	Right          Reference     `json:"right"`
	LeftInputs     []Reference   `json:"left_inputs,omitempty"`
	RightInputs    []Reference   `json:"right_inputs,omitempty"`
	LeftTransform  *KeyTransform `json:"left_transform,omitempty"`
	RightTransform *KeyTransform `json:"right_transform,omitempty"`
}
type DeclaredRelation struct {
	ID         string             `json:"id"`
	Revision   int64              `json:"revision"`
	State      string             `json:"state"` // draft, approved, revoked; revisions never reuse numbers
	Definition RelationDefinition `json:"definition"`
	Bindings   []RelationBinding  `json:"bindings,omitempty"`
	Actor      string             `json:"actor"`
	UpdatedAt  time.Time          `json:"updated_at"`
	Inference  *InferredSupport   `json:"inference,omitempty"`
}

// MeaningRepository is trusted persistence, not a caller/model capability.
// Every mutation uses CAS and increments revision. Approval authority belongs
// to a separately authorized host operation; text never grants it.
type MeaningRepository interface {
	GetDescription(context.Context, string, string) (Description, error)
	SaveDescription(context.Context, string, int64, Description) (Description, error)
	SearchDescriptions(context.Context, string, DescriptionSearch) (DescriptionPage, error)
	GetRelation(context.Context, string, string) (DeclaredRelation, error)
	SaveRelation(context.Context, string, int64, DeclaredRelation) (DeclaredRelation, error)
	SearchRelations(context.Context, string, RelationSearch) (RelationPage, error)
}

// RelationSetReader reads the authority vector in one consistent repository
// snapshot. Sequential independent reads cannot authorize a multi-join result.
// The current PostgreSQL adapter bounds a read to 32 distinct mapping IDs.
type RelationSetReader interface {
	GetRelations(context.Context, string, []string) ([]DeclaredRelation, error)
}

var meaningID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

func ValidMeaningID(id string) bool { return meaningID.MatchString(id) }
func validText(s string, n int) bool {
	return len(s) <= n && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func (s DescriptionScope) Validate(tenant string) error {
	if s.Relationship != "" && (!ValidMeaningID(s.Relationship) || s.Field != "" || len(s.Collections) < 1 || len(s.Collections) > 2) {
		return ErrSearch
	}
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil || len(s.Collections) > 32 || !validText(s.Field, 128) || (s.Field != "" && len(s.Collections) != 1) {
		return ErrSearch
	}
	seen := map[string]bool{}
	for _, c := range s.Collections {
		if (jsonprofile.Collection{TenantID: tenant, CollectionID: c}).Validate() != nil || seen[c] {
			return ErrSearch
		}
		seen[c] = true
	}
	return nil
}
func (d Description) Validate(tenant string) error {
	if !ValidMeaningID(d.ID) || !validText(d.Text, 8192) || (!d.Deleted && strings.TrimSpace(d.Text) == "") || !validText(d.Actor, 256) || d.Actor == "" || len(d.Aliases) > 16 {
		return ErrSearch
	}
	for _, alias := range d.Aliases {
		if !validText(alias, 256) || strings.TrimSpace(alias) == "" {
			return ErrSearch
		}
	}
	if d.Generated {
		p := d.Provenance
		if !strings.HasPrefix(d.ID, "generated.") || !strings.HasPrefix(d.Actor, "system-generated/") ||
			p == nil || !validText(p.Model, 256) || p.Model == "" ||
			!validText(p.PromptRevision, 256) || p.PromptRevision == "" ||
			!validText(p.InputRevision, 2048) || p.InputRevision == "" ||
			(p.SampleDigest != "" && len(p.SampleDigest) != 64) {
			return ErrSearch
		}
	} else if d.Provenance != nil || len(d.Aliases) != 0 {
		return ErrSearch
	}
	return d.Scope.Validate(tenant)
}
func (d RelationDefinition) Validate(tenant string) error {
	if d.KeyMode != "" && d.KeyMode != ElementTupleV1 {
		return ErrSearch
	}
	for _, e := range []RelationEndpoint{d.Left, d.Right} {
		if (jsonprofile.Collection{TenantID: tenant, CollectionID: e.Collection}).Validate() != nil || e.Generation < 1 {
			return ErrSearch
		}
	}
	if d.Left.Collection == d.Right.Collection || len(d.Pairs) < 1 || len(d.Pairs) > 4 || !validText(d.Description, 8192) {
		return ErrSearch
	}
	left, right := map[string]bool{}, map[string]bool{}
	for _, p := range d.Pairs {
		if d.KeyMode == ElementTupleV1 && (p.LeftTransform != nil || p.RightTransform != nil) {
			return ErrSearch
		}
		if validateKey(p.Left, p.Type, p.LeftTransform) != nil || validateKey(p.Right, p.Type, p.RightTransform) != nil || (p.Type != "string" && p.Type != "integer" && p.Type != "boolean") {
			return ErrSearch
		}
		for _, id := range KeyFields(p.Left, p.LeftTransform) {
			if left[id] {
				return ErrSearch
			}
			left[id] = true
		}
		for _, id := range KeyFields(p.Right, p.RightTransform) {
			if right[id] {
				return ErrSearch
			}
			right[id] = true
		}
	}
	return nil
}

func (d DeclaredRelation) Validate(tenant string) error {
	if d.Inference != nil {
		return ErrSearch
	} // system-owned evidence cannot be caller-written
	if !ValidMeaningID(d.ID) || d.Definition.Validate(tenant) != nil || d.Actor == "" || !validText(d.Actor, 256) {
		return ErrSearch
	}
	switch d.State {
	case "draft", "revoked":
		if len(d.Bindings) != 0 {
			return ErrSearch
		}
	case "approved":
		if len(d.Bindings) != len(d.Definition.Pairs) {
			return ErrSearch
		}
	default:
		return ErrSearch
	}
	return nil
}

// ValidateRetrieved permits the system-owned executable state on trusted
// repository reads without allowing callers to persist that state.
func (d DeclaredRelation) ValidateRetrieved(tenant string) error {
	if d.State == AutomaticInferredState {
		if d.Inference == nil || !d.Inference.Valid() {
			return ErrSearch
		}
		d.State = "approved"
		d.Inference = nil
	}
	if d.State == AutomaticVerifiedState {
		d.State = "approved"
	}
	return d.Validate(tenant)
}

// BindRelation validates inferred types and explicit scalar/element-tuple mode;
// keys are tuples, not ambiguous concatenated strings. Null/missing components
// never match. Array ancestry is part of each approved binding.
func BindRelation(d RelationDefinition, left, right Generation) ([]RelationBinding, error) {
	if d.Validate(left.Profile.Source.TenantID) != nil || left.Profile.Source.TenantID != right.Profile.Source.TenantID || left.Profile.Source.CollectionID != d.Left.Collection || right.Profile.Source.CollectionID != d.Right.Collection {
		return nil, ErrField
	}
	bindings := make([]RelationBinding, 0, len(d.Pairs))
	for _, p := range d.Pairs {
		l, li, e := bindKey(left, p.Left, p.Type, p.LeftTransform)
		if e != nil {
			return nil, e
		}
		r, ri, e := bindKey(right, p.Right, p.Type, p.RightTransform)
		if e != nil {
			return nil, e
		}
		if l.Type != p.Type || r.Type != p.Type || (d.KeyMode == "" && (len(l.ArrayPaths) > 0 || len(r.ArrayPaths) > 0)) {
			return nil, ErrField
		}
		bindings = append(bindings, RelationBinding{Left: l, Right: r, LeftInputs: li, RightInputs: ri, LeftTransform: copyTransform(p.LeftTransform), RightTransform: copyTransform(p.RightTransform)})
	}
	var lc, rc [][][]string
	for _, b := range bindings {
		lc = append(lc, b.Left.ArrayPaths)
		rc = append(rc, b.Right.ArrayPaths)
	}
	if _, err := CorrelatedArrayChain(lc...); err != nil {
		return nil, err
	}
	if _, err := CorrelatedArrayChain(rc...); err != nil {
		return nil, err
	}
	return bindings, nil
}

// Generation changes alone do not invalidate stable semantic mappings. Each
// query still pins and verifies NEW matching schema/data cuts, and rechecks the
// approved field/type/array binding. Drift, removal or mapping edits refuse.
func ValidateApproved(r DeclaredRelation, left, right Generation) error {
	if r.State != "approved" || r.Revision < 1 {
		return ErrConflict
	}
	b, e := BindRelation(r.Definition, left, right)
	if e != nil {
		return e
	}
	if !reflect.DeepEqual(b, r.Bindings) {
		return ErrConflict
	}
	return nil
}

func ExecutableRelationState(state string) bool {
	return state == "approved" || state == AutomaticVerifiedState || state == AutomaticInferredState
}

func ValidateSystemVerified(r DeclaredRelation, left, right Generation) error {
	if (r.State != AutomaticVerifiedState && r.State != AutomaticInferredState) || r.Revision < 1 {
		return ErrConflict
	}
	if r.State == AutomaticInferredState && (r.Inference == nil || !r.Inference.Valid()) {
		return ErrConflict
	}
	b, err := BindRelation(r.Definition, left, right)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(b, r.Bindings) {
		return ErrConflict
	}
	return nil
}
