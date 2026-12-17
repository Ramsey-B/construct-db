package fieldvalue

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

// PhysicalCut identifies one published derived Iceberg table cut. It is kept
// engine-neutral so coverage-dependent automation can be scheduled without
// importing a concrete lake adapter.
type PhysicalCut struct {
	Table    string `json:"table"`
	UUID     string `json:"uuid"`
	Snapshot string `json:"snapshot"`
}

func (c PhysicalCut) valid() bool { return c.Table != "" && c.UUID != "" && c.Snapshot != "" }

// CoverageIdentity changes whenever the authoritative source or either
// occurrence/posting cut for a collection changes. Its digest is suitable as a
// durable background-job input revision; it contains no field values.
type CoverageIdentity struct {
	Source               SourceCut   `json:"source"`
	Occurrences          PhysicalCut `json:"occurrences"`
	Postings             PhysicalCut `json:"postings"`
	ExtractionVersion    string      `json:"extraction_version"`
	NormalizationVersion string      `json:"normalization_version"`
	DigestKeyID          string      `json:"digest_key_id"`
}

func (c CoverageIdentity) Revision() (string, error) {
	if !c.Source.Valid() || !c.Occurrences.valid() || !c.Postings.valid() ||
		c.Occurrences.Table == c.Postings.Table || c.ExtractionVersion == "" ||
		c.NormalizationVersion == "" || c.DigestKeyID == "" {
		return "", errors.New("invalid field-value coverage identity")
	}
	wire, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:]), nil
}
