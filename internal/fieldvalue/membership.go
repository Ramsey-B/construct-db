package fieldvalue

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
)

// MembershipProjectionVersion identifies the logical, engine-neutral projection
// contract. Physical Parquet layouts may evolve without changing this version as
// long as they preserve the exact rows and source binding defined here.
const MembershipProjectionVersion = "digest-field-membership-v1"

// Membership is the smallest row needed to discover fields that share a typed
// value. It deliberately contains no record ID, revision, raw value, count or array
// position. Those remain in the exact occurrence/posting data used for measurement.
type Membership struct {
	Scope
	FieldID     string `json:"field_id"`
	Type        string `json:"type"`
	ValueDigest string `json:"value_digest"`
	DigestKeyID string `json:"digest_key_id"`
}

func (m Membership) Valid() bool {
	if !m.Scope.Valid() || m.FieldID == "" || !validType(m.Type) || m.DigestKeyID == "" {
		return false
	}
	b, err := hex.DecodeString(m.ValueDigest)
	return err == nil && len(b) == 32
}

// MembershipSource binds one collection's membership rows to both its complete
// logical coverage and the immutable posting snapshot read by the builder.
type MembershipSource struct {
	Coverage Coverage  `json:"coverage"`
	Postings SourceCut `json:"postings"`
	// Producer revision changes on extraction, never on equivalent physical rebases.
	ContentRevision string `json:"content_revision,omitempty"`
}

func (s MembershipSource) Valid() bool {
	return s.Coverage.Complete() && s.Postings.Valid()
}

// MembershipProjection is the publication descriptor for one complete immutable
// generation. Missing or invalid descriptors are not usable for nomination.
type MembershipProjection struct {
	Tenant        string             `json:"tenant"`
	Namespace     string             `json:"namespace"`
	Generation    string             `json:"generation"`
	Projection    SourceCut          `json:"projection"`
	Sources       []MembershipSource `json:"sources"`
	SourceProof   string             `json:"source_proof"`
	Rows          int64              `json:"rows"`
	Objects       int                `json:"objects"`
	Layout        string             `json:"layout"`
	Extraction    string             `json:"extraction_version"`
	Normalization string             `json:"normalization_version"`
	DigestKeyID   string             `json:"digest_key_id"`
}

func (p MembershipProjection) Complete() bool {
	if p.Tenant == "" || p.Namespace == "" || p.Generation == "" || !p.Projection.Valid() ||
		len(p.Sources) == 0 || p.Rows < 0 || p.Objects < 1 || p.Layout != MembershipProjectionVersion ||
		p.Extraction != ExtractionVersion || p.Normalization != NormalizationVersion || p.DigestKeyID == "" {
		return false
	}
	for _, source := range p.Sources {
		if !source.Valid() || source.Coverage.Tenant != p.Tenant || source.Coverage.Namespace != p.Namespace ||
			source.Coverage.Extraction != p.Extraction || source.Coverage.Normalization != p.Normalization ||
			source.Coverage.DigestKeyID != p.DigestKeyID {
			return false
		}
	}
	proof, err := MembershipSourceProof(p.Sources)
	return err == nil && proof == p.SourceProof
}

// Covers returns true only when the descriptor is complete and binds exactly the
// supplied logical content. Proven equivalent physical cuts remain usable;
// legacy descriptors without revisions still require identical snapshots.
func (p MembershipProjection) Covers(sources []MembershipSource) bool {
	if !p.Complete() || len(sources) != len(p.Sources) {
		return false
	}
	proof, err := MembershipSourceProof(sources)
	return err == nil && proof == p.SourceProof
}

// MembershipSourceProof creates an order-independent proof over every complete
// collection coverage and producer content revision (physical cut for legacy data).
func MembershipSourceProof(sources []MembershipSource) (string, error) {
	if len(sources) == 0 {
		return "", ErrInvalid
	}
	canonical := append([]MembershipSource(nil), sources...)
	first := canonical[0].Coverage
	scopes := make(map[Scope]bool, len(canonical))
	for _, source := range canonical {
		if !source.Valid() {
			return "", ErrInvalid
		}
		coverage := source.Coverage
		if coverage.Tenant != first.Tenant || coverage.Namespace != first.Namespace || coverage.Extraction != first.Extraction ||
			coverage.Normalization != first.Normalization || coverage.DigestKeyID != first.DigestKeyID || scopes[coverage.Scope] {
			return "", ErrInvalid
		}
		scopes[coverage.Scope] = true
	}
	sort.Slice(canonical, func(i, j int) bool { return membershipSourceOrder(canonical[i], canonical[j]) < 0 })
	h := sha256.New()
	for _, source := range canonical {
		key := membershipSourceKey(source)
		h.Write([]byte(key))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func membershipSourceKey(source MembershipSource) string {
	if source.ContentRevision != "" {
		// Domain separation keeps old snapshot-only descriptors conservative.
		// Physical cuts remain in the descriptor and immutable build/input receipts.
		wire, _ := json.Marshal(struct {
			Coverage               Coverage
			Table, ContentRevision string
		}{source.Coverage, source.Postings.TableUUID, source.ContentRevision})
		return "content-v1:" + string(wire)
	}
	c := source.Coverage
	wire, _ := json.Marshal(struct {
		Tenant, Namespace, Collection, SourceTable, SourceSnapshot, PostingTable, PostingSnapshot string
		ExpectedRecords, IndexedRecords                                                           int64
		Extraction, Normalization, DigestKeyID                                                    string
	}{c.Tenant, c.Namespace, c.Collection, c.Source.TableUUID, c.Source.Snapshot, source.Postings.TableUUID,
		source.Postings.Snapshot, c.ExpectedRecords, c.IndexedRecords, c.Extraction, c.Normalization, c.DigestKeyID})
	return string(wire)
}

func membershipSourceOrder(a, b MembershipSource) int {
	ak, bk := membershipSourceKey(a), membershipSourceKey(b)
	if ak < bk {
		return -1
	}
	if ak > bk {
		return 1
	}
	return 0
}

type membershipKey struct {
	scope       Scope
	fieldID     string
	kind        string
	digest      string
	digestKeyID string
}

// BuildMemberships is the exact test-sized projection oracle. Production builders
// must externally deduplicate and sort the same key under bounded memory.
func BuildMemberships(postings []ValuePosting) ([]Membership, error) {
	distinct := make(map[membershipKey]Membership, len(postings))
	for _, posting := range postings {
		if !posting.Valid() {
			return nil, ErrInvalid
		}
		key := membershipKey{scope: posting.Scope, fieldID: posting.FieldID, kind: posting.Type, digest: posting.ValueDigest, digestKeyID: posting.DigestKeyID}
		distinct[key] = Membership{Scope: posting.Scope, FieldID: posting.FieldID, Type: posting.Type, ValueDigest: posting.ValueDigest, DigestKeyID: posting.DigestKeyID}
	}
	out := make([]Membership, 0, len(distinct))
	for _, membership := range distinct {
		if !membership.Valid() {
			return nil, ErrInvalid
		}
		out = append(out, membership)
	}
	sort.Slice(out, func(i, j int) bool { return membershipOrder(out[i], out[j]) < 0 })
	return out, nil
}

func membershipOrder(a, b Membership) int {
	for _, values := range [][2]string{{a.Tenant, b.Tenant}, {a.Namespace, b.Namespace}, {a.ValueDigest, b.ValueDigest}, {a.Type, b.Type}, {a.Collection, b.Collection}, {a.FieldID, b.FieldID}, {a.DigestKeyID, b.DigestKeyID}} {
		if values[0] < values[1] {
			return -1
		}
		if values[0] > values[1] {
			return 1
		}
	}
	return 0
}
