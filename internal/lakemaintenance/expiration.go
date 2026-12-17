package lakemaintenance

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
)

const expirationProperty = "jsonstorage.cleanup.metadata-expiration"

// Explicit IDs from the authority's persisted job. No age-based reselection,
// object paths, FileIO or post-commit deletion are accepted by this operation.
type ExpirationRequest struct {
	TableUUID        string
	MetadataLocation string
	SnapshotID       int64
	Digest           string
	Expire           []int64
	Retain           []int64
	Rotation         *metadataRotation `json:",omitempty"`
}
type ExpirationResult struct {
	TableUUID        string
	MetadataLocation string
	SnapshotID       int64
	Digest           string
	Replayed         bool
}

func (r ExpirationRequest) valid() bool {
	_, err := hex.DecodeString(r.Digest)
	wire, _ := json.Marshal(r)
	// History is proven incrementally by the authority. Bound the command by
	// its existing frame budget, not the old one-attempt snapshot-scan limit.
	if err != nil || len(wire) > 16384 || len(r.Digest) != 64 || len(r.TableUUID) != 36 || len(r.MetadataLocation) == 0 || len(r.MetadataLocation) > 4096 || r.SnapshotID <= 0 || len(r.Expire) == 0 || len(r.Expire) > 16 || len(r.Retain) == 0 {
		return false
	}
	seen := map[int64]bool{}
	for _, ids := range [][]int64{r.Expire, r.Retain} {
		for i, id := range ids {
			if id <= 0 || seen[id] || i > 0 && ids[i-1] >= id {
				return false
			}
			seen[id] = true
		}
	}
	return slices.Contains(r.Retain, r.SnapshotID) && (r.Rotation == nil || r.Rotation.valid())
}

func expirationState(meta table.Metadata, r ExpirationRequest, expired bool) error {
	if meta.Version() != 2 || meta.TableUUID().String() != r.TableUUID || meta.CurrentSnapshot() == nil || meta.CurrentSnapshot().SnapshotID != r.SnapshotID {
		return ErrConflict
	}
	if v := meta.Properties()["write.metadata.delete-after-commit.enabled"]; v != "" && v != "false" {
		return errors.New("catalog metadata cleanup must remain disabled")
	}
	want := slices.Clone(r.Retain)
	if !expired {
		want = append(want, r.Expire...)
	}
	slices.Sort(want)
	var actual []int64
	for _, s := range meta.Snapshots() {
		actual = append(actual, s.SnapshotID)
	}
	slices.Sort(actual)
	if !slices.Equal(want, actual) {
		return ErrConflict
	}
	for _, ref := range meta.Refs() {
		if slices.Contains(r.Expire, ref.SnapshotID) {
			return ErrConflict
		}
	}
	return nil
}

// ExpireMetadata uses maintained REST update/requirement types. The upstream
// age-based ExpireSnapshots action cannot express an exact frozen ID set. Its
// RemoveSnapshots update can, with postCommit=false. No direct FileIO is opened.
// Exclusive managed-table authority must exclude bypass schema/ref writers.
func ExpireMetadata(ctx context.Context, c Config, r ExpirationRequest) (ExpirationResult, error) {
	var out ExpirationResult
	valid := regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`)
	if !r.valid() || !valid.MatchString(c.Namespace) || !valid.MatchString(c.Table) || c.Catalog == "" || c.Warehouse == "" {
		return out, errors.New("invalid metadata expiration request")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cat, err := rest.NewCatalog(ctx, "expiration", c.Catalog, rest.WithWarehouseLocation(c.Warehouse), rest.WithCustomTransport(&catalogTransport{base: http.DefaultTransport}), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}))
	if err != nil {
		return out, err
	}
	id := table.Identifier{c.Namespace, c.Table}
	loaded, err := cat.LoadTable(ctx, id)
	if err != nil {
		return out, err
	}
	marker, _ := json.Marshal(r)
	replayed := loaded.Properties()[expirationProperty] == string(marker)
	if err = expirationState(loaded.Metadata(), r, replayed); err != nil {
		return out, err
	}
	reqs := []table.Requirement{table.AssertTableUUID(loaded.Metadata().TableUUID()), table.AssertRefSnapshotID("main", &r.SnapshotID)}
	for name, ref := range loaded.Metadata().Refs() {
		if name != "main" {
			value := ref.SnapshotID
			reqs = append(reqs, table.AssertRefSnapshotID(name, &value))
		}
	}
	if !replayed {
		if loaded.MetadataLocation() != r.MetadataLocation {
			return out, ErrConflict
		}
		props := iceberg.Properties{expirationProperty: string(marker)}
		if r.Rotation != nil {
			if _, custom := loaded.Properties()[historyLimit]; custom || !r.Rotation.matchesBase(historyFiles(loaded.Metadata()), r.MetadataLocation) {
				return out, ErrConflict
			}
			props[historyLimit] = r.Rotation.limit()
		}
		_, _, err = cat.CommitTable(ctx, id, reqs, []table.Update{table.NewRemoveSnapshotsUpdate(r.Expire, false), table.NewSetPropertiesUpdate(props)})
		if err != nil {
			if errors.Is(err, rest.ErrCommitFailed) {
				return out, ErrConflict
			}
			return out, errors.Join(ErrUnknown, err)
		}
	}
	// Reconcile from a fresh authoritative read, including replay after lost reply.
	verified, err := cat.LoadTable(ctx, id)
	if err != nil {
		return out, errors.Join(ErrUnknown, err)
	}
	if verified.Properties()[expirationProperty] != string(marker) || verified.MetadataLocation() == r.MetadataLocation {
		return out, ErrUnknown
	}
	if err = expirationState(verified.Metadata(), r, true); err != nil {
		return out, err
	}
	if rot := r.Rotation; rot != nil {
		// A lost response at either commit resumes from the same marker. Keep
		// publication fenced until the default policy and exact suffix are back.
		limit, set := verified.Properties()[historyLimit]
		if set {
			if limit != rot.limit() || !rot.matchesSuffix(historyFiles(verified.Metadata()), r.MetadataLocation, false) {
				return out, ErrUnknown
			}
			intermediate := verified.MetadataLocation()
			if _, _, err = cat.CommitTable(ctx, id, reqs, []table.Update{table.NewRemovePropertiesUpdate([]string{historyLimit})}); err != nil {
				return out, errors.Join(ErrUnknown, err)
			}
			verified, err = cat.LoadTable(ctx, id)
			if err != nil {
				return out, errors.Join(ErrUnknown, err)
			}
			log := historyFiles(verified.Metadata())
			if len(log) == 0 || log[len(log)-1] != intermediate || verified.MetadataLocation() == intermediate {
				return out, ErrUnknown
			}
		}
		_, set = verified.Properties()[historyLimit]
		if set || verified.Properties()[expirationProperty] != string(marker) || verified.MetadataLocation() == r.MetadataLocation || expirationState(verified.Metadata(), r, true) != nil || !rot.matchesSuffix(historyFiles(verified.Metadata()), r.MetadataLocation, true) {
			return out, ErrUnknown
		}
	}
	return ExpirationResult{TableUUID: r.TableUUID, MetadataLocation: verified.MetadataLocation(), SnapshotID: r.SnapshotID, Digest: r.Digest, Replayed: replayed}, nil
}
