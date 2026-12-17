package fileplane

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

const profilePageBytes = 128 << 10
const profilePageRows = 64
const profileCheckpointBytes = 6 << 20

type profileProgress struct {
	Version    string          `json:"version"`
	Collection string          `json:"collection"`
	ID         string          `json:"id"`
	Rows       int64           `json:"rows"`
	Bytes      int64           `json:"bytes"`
	Summary    *SliceProfile   `json:"summary"`
	Private    json.RawMessage `json:"private"`
}

type profileProgressEnvelope struct {
	Payload json.RawMessage `json:"payload"`
	Digest  string          `json:"sha256"`
}

func encodeProfileProgress(p *profileProgress) ([]byte, error) {
	b, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	out, err := json.Marshal(profileProgressEnvelope{b, fmt.Sprintf("%x", sha256.Sum256(b))})
	if len(out) > profileCheckpointBytes {
		return nil, errors.New("profile checkpoint byte budget")
	}
	return out, err
}

func profileLimits() jsonprofile.Limits {
	l := jsonprofile.DefaultLimits()
	l.Fields, l.MetadataBytes, l.Records = 64, 32<<10, 1024
	return l
}

func restoreProfileProgress(a *profileAttempt) (*profileProgress, map[string]*jsonprofile.Evidence, error) {
	p := &profileProgress{Version: "profile-progress-v2"}
	profiles := map[string]*jsonprofile.Evidence{}
	if len(a.Checkpoint) == 0 {
		return p, profiles, nil
	}
	bad := errors.New("invalid profile checkpoint")
	if len(a.Checkpoint) > profileCheckpointBytes {
		return nil, nil, bad
	}
	var env profileProgressEnvelope
	if json.Unmarshal(a.Checkpoint, &env) != nil || env.Digest != fmt.Sprintf("%x", sha256.Sum256(env.Payload)) {
		return nil, nil, bad
	}
	if json.Unmarshal(env.Payload, p) != nil {
		return nil, nil, bad
	}
	canonical, e := encodeProfileProgress(p)
	if e != nil || !bytes.Equal(canonical, a.Checkpoint) || (p.Version != "profile-progress-v1" && p.Version != "profile-progress-v2") || p.Rows < 1 || p.Bytes < 1 || p.Summary == nil {
		return nil, nil, bad
	}
	// Old checkpoints are source-bound in exactly the same way; upgrade only
	// after validating their original bounds, without replaying consumed rows.
	if p.Version == "profile-progress-v1" && (p.Rows > 1024 || p.Bytes > 4<<20) {
		return nil, nil, bad
	}
	p.Version = "profile-progress-v2"
	s := p.Summary
	if s.Version != "slice-profile-v1" || s.Slice != a.Slice || s.Generation != a.Generation || s.RawSnapshot != a.Source.RawSnapshot || s.RouteVersion != a.Source.RouteVersion {
		return nil, nil, bad
	}
	if _, e := (jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: a.Tenant, CollectionID: p.Collection}, RecordID: p.ID}).Encoding(); e != nil {
		return nil, nil, bad
	}
	evidence, e := decodeSliceEvidence(s, p.Private)
	if e != nil {
		return nil, nil, bad
	}
	seen := int64(0)
	for _, ev := range evidence {
		x := ev.Summary()
		if !ev.IsLeaf() || ev.Partition() != a.Prefix || x.Source.TenantID != a.Tenant || x.Source.Slice != a.Slice || x.Source.Snapshot != fmt.Sprintf("%s@%d", a.Namespace, a.Source.RawSnapshot) || x.Limits != profileLimits() || profiles[x.Source.CollectionID] != nil {
			return nil, nil, bad
		}
		if x.RecordsSeen > math.MaxInt64-seen || x.Source.CollectionID > p.Collection {
			return nil, nil, bad
		}
		profiles[x.Source.CollectionID] = ev
		seen += x.RecordsSeen
	}
	if seen != int64(p.Rows) || profiles[p.Collection] == nil {
		return nil, nil, bad
	}
	return p, profiles, nil
}

// Bound the SQL result itself, not merely the client's decoded buffer. UTF-8
// data can expand by at most 6x when JSON escaped. At most 128 KiB of source
// strings plus 64 rows of framing fits the unchanged 2-MiB protocol page cap.
// An oversized first record returns a null body sentinel, never disappears.
func profilePageSQL(a *profileAttempt, p *profileProgress) string {
	cursor := ""
	if p.Rows > 0 {
		cursor = " AND (collection>" + sqlString(p.Collection) + " OR (collection=" + sqlString(p.Collection) + " AND id>" + sqlString(p.ID) + "))"
	}
	return fmt.Sprintf(`WITH candidates AS (
 SELECT collection,id,body,length(to_utf8(body))+length(to_utf8(collection))+length(to_utf8(id)) AS weight
 FROM lake.%s.raw FOR VERSION AS OF %d WHERE tenant=%s AND slice=%s%s
 ORDER BY collection,id LIMIT %d
), bounded AS (
 SELECT *,count(*) OVER () AS candidate_count,row_number() OVER (ORDER BY collection,id) AS ordinal,
 sum(weight) OVER (ORDER BY collection,id ROWS UNBOUNDED PRECEDING) AS accumulated FROM candidates
)
SELECT collection,id,CASE WHEN weight<=%d THEN body ELSE NULL END,candidate_count
FROM bounded WHERE ordinal=1 OR accumulated<=%d ORDER BY collection,id`, a.Namespace, a.Source.RawSnapshot, sqlString(a.Tenant), sqlString(a.Slice), cursor, profilePageRows, profilePageBytes, profilePageBytes)
}

func consumeProfilePage(a *profileAttempt, p *profileProgress, profiles map[string]*jsonprofile.Evidence, result trino.Result) error {
	if len(result.Rows) > profilePageRows {
		return errors.New("profile page row budget")
	}
	pageBytes := 0
	candidates := 0
	next := *p
	pages := map[string]*jsonprofile.Profiler{}
	for _, row := range result.Rows {
		if len(row) != 4 {
			return errors.New("profile page shape")
		}
		var count int
		if json.Unmarshal(row[3], &count) != nil || count < len(result.Rows) || count > profilePageRows || (candidates != 0 && candidates != count) {
			return errors.New("profile candidate count")
		}
		candidates = count
		var collection, id string
		var body *string
		if json.Unmarshal(row[0], &collection) != nil || json.Unmarshal(row[1], &id) != nil || json.Unmarshal(row[2], &body) != nil {
			return errors.New("profile page encoding")
		}
		if body == nil {
			return errors.New("profile record exceeds bounded page")
		}
		if _, err := (jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: a.Tenant, CollectionID: collection}, RecordID: id}).Encoding(); err != nil {
			return err
		}
		if next.Rows > 0 && (collection < next.Collection || (collection == next.Collection && id <= next.ID)) {
			return errors.New("profile cursor did not advance")
		}
		pageBytes += len(collection) + len(id) + len(*body)
		if pageBytes > profilePageBytes {
			return errors.New("profile page byte budget")
		}
		weight := int64(len(collection) + len(*body))
		if next.Rows == math.MaxInt64 || weight > math.MaxInt64-next.Bytes {
			return errors.New("profile cumulative counter overflow")
		}
		next.Rows++
		next.Bytes += weight
		prof := pages[collection]
		if prof == nil {
			if len(pages) >= 32 {
				return errors.New("profile collection fanout budget")
			}
			var err error
			prof, err = jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: a.Tenant, CollectionID: collection}, Slice: a.Slice, Snapshot: fmt.Sprintf("%s@%d", a.Namespace, a.Source.RawSnapshot)}, profileLimits())
			if err != nil {
				return err
			}
			pages[collection] = prof
		}
		if err := prof.Observe([]byte(*body)); err != nil && !errors.Is(err, jsonprofile.ErrIncomplete) {
			return err
		}
		next.Collection, next.ID = collection, id
	}
	// Validate the complete page and all unions before advancing either cursor
	// or evidence. A failed merge cannot leave a half-consumed checkpoint.
	merged := map[string]*jsonprofile.Evidence{}
	for name, prior := range profiles {
		merged[name] = prior
	}
	for name, prof := range pages {
		e, err := prof.Evidence(a.Prefix)
		if err != nil {
			return err
		}
		merged[name], err = jsonprofile.AppendLeafPage(profiles[name], e)
		if err != nil {
			return err
		}
	}
	if len(merged) > 32 {
		return errors.New("profile collection fanout budget")
	}
	for name, e := range merged {
		profiles[name] = e
	}
	*p = next
	return nil
}

// Called only after every row and its count have been validated. A short result
// alone is not EOF: byte packing may have excluded some of the candidate rows.
func profilePageComplete(result trino.Result) bool {
	if len(result.Rows) == 0 {
		return true
	}
	var candidates int
	if len(result.Rows[0]) != 4 || json.Unmarshal(result.Rows[0][3], &candidates) != nil {
		return false
	}
	return candidates < profilePageRows && candidates == len(result.Rows)
}
