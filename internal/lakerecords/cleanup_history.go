package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
)

// Keep the two newest prior metadata locations plus the pre-expiration
// head. Rotate only on default-managed tables, never change user policy.
const minRotationHistory = 8
const maxRotationHistory = 100

type metadataHistoryEntry struct {
	File string `json:"metadata-file"`
}

// The maintenance child checks both digests against the live catalog and
// verifies the retained suffix again after each catalog transition.
type metadataRotation struct {
	Keep              int
	Removed, Retained string
}

func historyDigest(paths []string) string {
	b, _ := json.Marshal(paths)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (s *RetentionSelection) planRotation(m retentionMetadata, pins map[string]bool, limit int) {
	if s.Reachability != manifestGraphProof || s.Rotation != nil || pins[""] ||
		len(m.History) < minRotationHistory || len(m.History) > maxRotationHistory {
		return
	}
	if _, custom := m.Properties["write.metadata.previous-versions-max"]; custom {
		return
	}
	base := s.Base.MetadataLocation
	paths := make([]string, 0, len(m.History)+1)
	seen := map[string]bool{base: true}
	n := min(len(m.History)-2, limit-len(s.CandidateFiles))
	for i, item := range m.History {
		if seen[item.File] || !retentionSibling(base, item.File, ".metadata.json") {
			return
		}
		seen[item.File] = true
		paths = append(paths, item.File)
		if pins[item.File] {
			n = min(n, i)
		}
	}
	// Leave room for both catalog commits. Do not rotate through a pin.
	if n < 2 {
		return
	}
	paths = append(paths, base)
	slices.Sort(paths[:n])
	s.Rotation = &metadataRotation{Keep: len(paths) - n, Removed: historyDigest(paths[:n]), Retained: historyDigest(paths[n:])}
	s.CandidateFiles = append(s.CandidateFiles, paths[:n]...)
	slices.Sort(s.CandidateFiles)
}

func (s RetentionSelection) validRotation() bool {
	var removed []string
	for _, p := range s.CandidateFiles {
		if strings.HasSuffix(p, ".metadata.json") {
			if p == s.Base.MetadataLocation || !retentionSibling(s.Base.MetadataLocation, p, ".metadata.json") {
				return false
			}
			removed = append(removed, p)
		}
	}
	r := s.Rotation
	return r.Keep >= 3 && len(removed) >= 2 && r.Keep+len(removed) <= maxRotationHistory+1 && len(r.Retained) == 64 && r.Removed == historyDigest(removed)
}

// The shard fence is already held. A new capture must load the current
// head after it pins a protected snapshot. A pre-fence capture may still
// be resolving its location, so any NULL defers rotation for this turn.
func (a *Admission) fieldMetadataPins(ctx context.Context, table string) (map[string]bool, error) {
	rows, err := a.control.QueryContext(ctx, `SELECT DISTINCT COALESCE(metadata_location,'')
 FROM lake_admission.field_value_pins WHERE namespace=$1 AND table_name=$2 LIMIT $3`, a.namespace, table, maxRotationHistory+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pins := map[string]bool{}
	for rows.Next() {
		var p string
		if err = rows.Scan(&p); err != nil {
			return nil, err
		}
		pins[p] = true
	}
	if len(pins) > maxRotationHistory {
		pins[""] = true
	}
	return pins, rows.Err()
}
