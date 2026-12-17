package lakemaintenance

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go/table"
)

const historyLimit = "write.metadata.previous-versions-max"

type metadataRotation struct {
	Keep              int
	Removed, Retained string
}

func (r metadataRotation) limit() string { return strconv.Itoa(r.Keep) }
func (r metadataRotation) valid() bool {
	for _, s := range []string{r.Removed, r.Retained} {
		if _, err := hex.DecodeString(s); err != nil || len(s) != 64 {
			return false
		}
	}
	return r.Keep >= 3 && r.Keep <= 99
}
func historyDigest(paths []string) string {
	b, _ := json.Marshal(paths)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func historyFiles(m table.Metadata) []string {
	var paths []string
	for e := range m.PreviousFiles() {
		if len(paths) >= 100 {
			return nil
		}
		paths = append(paths, e.MetadataFile)
	}
	return paths
}

func (r metadataRotation) validObjects(paths []string) bool {
	var removed []string
	for _, p := range paths {
		if strings.HasSuffix(p, ".metadata.json") {
			removed = append(removed, p)
		}
	}
	return r.valid() && len(removed) >= 2 && len(removed)+r.Keep <= 101 && historyDigest(removed) == r.Removed
}

// Rebuild both sides from the catalog, independently of the object request.
// The object binding is sorted. The retained suffix preserves commit order.
func (r metadataRotation) matchesBase(log []string, base string) bool {
	n := len(log) + 1 - r.Keep
	if n < 2 || n > len(log) || len(log) > 100 {
		return false
	}
	seen := map[string]bool{base: true}
	for _, file := range log {
		if seen[file] || !strings.HasSuffix(file, ".metadata.json") {
			return false
		}
		seen[file] = true
	}
	prefix := slices.Clone(log[:n])
	slices.Sort(prefix)
	return historyDigest(prefix) == r.Removed && r.matchesSuffix(append(slices.Clone(log[n:]), base), base, false)
}
func (r metadataRotation) matchesSuffix(log []string, base string, restored bool) bool {
	if restored {
		if len(log) != r.Keep+1 || log[r.Keep] == "" || log[r.Keep] == base {
			return false
		}
		log = log[:r.Keep]
	}
	return len(log) == r.Keep && log[len(log)-1] == base && historyDigest(log) == r.Retained
}
