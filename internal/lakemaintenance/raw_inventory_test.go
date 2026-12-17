package lakemaintenance

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// A stopped fixture can also supply its PostgreSQL digest checkpoint.
// Compare all three cuts against actual Iceberg head files, independently
// of the producer. Statistics are sidecars referenced only by the checkpoint.
type inventoryReceipt struct {
	Source  string
	Bytes   int64
	Version string `json:"version_id"`
}

type inventoryDigest struct {
	PendingVersions []ObjectVersion
	Cuts            []struct {
		UUID     string `json:"table_uuid"`
		Snapshot string
	}
	Collections map[string]struct {
		Fields, Stats inventoryReceipt
		Ranges        map[string]struct{ Values, Members inventoryReceipt }
	}
}

func (d inventoryDigest) verify(t *testing.T, uuid string, snapshot int64, root string, head, visible map[string]int64, versions map[string]string) bool {
	t.Helper()
	for i, cut := range d.Cuts {
		if cut.UUID != uuid {
			continue
		}
		if cut.Snapshot != strconv.FormatInt(snapshot, 10) {
			t.Fatal("digest checkpoint snapshot differs from catalog", uuid)
		}
		var payloadBytes, statsBytes, outsideBytes int64
		payload, stats := map[string]int64{}, map[string]int64{}
		check := func(r inventoryReceipt, sidecar bool) {
			t.Helper()
			base, files := root+"data/digest/", payload
			if sidecar {
				base, files = root+"digest-stats/", stats
			}
			if !strings.HasPrefix(r.Source, base) || r.Bytes <= 0 || visible[r.Source] != r.Bytes ||
				r.Version == "" || r.Version == "null" || versions[r.Source] != r.Version || files[r.Source] != 0 {
				t.Fatal("invalid or missing digest checkpoint file", uuid)
			}
			files[r.Source] = r.Bytes
			if sidecar {
				statsBytes += r.Bytes
			} else {
				payloadBytes += r.Bytes
			}
		}
		for _, c := range d.Collections {
			switch i {
			case 0:
				for _, pair := range c.Ranges {
					check(pair.Values, false)
				}
			case 1:
				check(c.Fields, false)
				check(c.Stats, true)
			case 2:
				for _, pair := range c.Ranges {
					check(pair.Members, false)
				}
			}
		}
		if len(payload) == 0 || !maps.Equal(payload, head) {
			t.Fatal("digest checkpoint file set differs from Iceberg head", uuid)
		}
		for path, n := range visible {
			if strings.HasPrefix(path, root+"digest-stats/") && stats[path] == 0 {
				outsideBytes += n
			}
		}
		t.Logf("digest_cut=%d payloads=%d payload_bytes=%d stats=%d stats_bytes=%d other_stats_bytes=%d", i, len(payload), payloadBytes, len(stats), statsBytes, outsideBytes)
		return true
	}
	return false
}

// Read-only cross-check for a stopped local storage-churn writer. Independently
// enumerate every retained snapshot with Iceberg Go, including delete files.
// A difference outside that set is diagnostic only, never deletion authority.
func TestRawRetentionInventory(t *testing.T) {
	tenant := os.Getenv("CHURN_INVENTORY_WAREHOUSE")
	if tenant == "" {
		t.Skip("requires a quiescent storage-churn warehouse")
	}
	if !regexp.MustCompile(`^storage_churn_[0-9]+_[0-9]+$`).MatchString(tenant) {
		t.Fatal("expected local storage-churn warehouse")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	store, err := objectClient(ctx, Config{S3Endpoint: "http://127.0.0.1:19000", S3Region: "us-east-1",
		S3Key: os.Getenv("CHURN_LOCAL_KEY"), S3Secret: os.Getenv("CHURN_LOCAL_SECRET")})
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string, out any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:18181/catalog/v1/"+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(out) != nil {
			t.Fatal("catalog read failed", res.StatusCode)
		}
	}
	var config struct{ Defaults map[string]string }
	get("config?warehouse="+tenant, &config)
	prefix := url.PathEscape(config.Defaults["prefix"]) + "/namespaces/"
	namespaces := []string{"generic"}
	all := os.Getenv("CHURN_ALL_TABLES") == "1"
	var digest inventoryDigest
	matched := map[string]bool{}
	if raw := os.Getenv("CHURN_DIGEST_RECEIPTS"); raw != "" {
		if !all || json.Unmarshal([]byte(raw), &digest) != nil || len(digest.Cuts) != 3 || len(digest.Collections) != 3 {
			t.Fatal("expected the three-collection fixture checkpoint and CHURN_ALL_TABLES=1")
		}
	}
	pending := map[string]string{}
	for _, obj := range digest.PendingVersions {
		if obj.Path == "" || obj.VersionID == "" || obj.VersionID == "null" || pending[obj.Path] != "" {
			t.Fatal("invalid pending deletion receipt")
		}
		pending[obj.Path] = obj.VersionID
	}
	var pendingBytes int64
	var pendingAvro, pendingJSON int
	var pendingAvroBytes, pendingJSONBytes int64
	if all {
		namespaces = append(namespaces, "fieldvalue")
	}
	for _, ns := range namespaces {
		tables := prefix + ns + "/tables"
		var listing struct {
			Identifiers []struct{ Name string }
			Next        string `json:"next-page-token"`
		}
		get(tables, &listing)
		const bucket = "trino-application"
		const origin = "s3://" + bucket + "/"
		var count, snapshots, files, extra, hidden, outsideAvro int
		var size, extraSize, hiddenSize, outsideAvroSize int64
		for _, id := range listing.Identifiers {
			if !all && !strings.HasPrefix(id.Name, "c_") {
				continue
			}
			count++
			var table struct {
				MetadataLocation string `json:"metadata-location"`
				Metadata         struct {
					Current  int64  `json:"current-snapshot-id"`
					UUID     string `json:"table-uuid"`
					Location string
					History  []struct {
						File string `json:"metadata-file"`
					} `json:"metadata-log"`
					Snapshots []struct {
						ID   int64  `json:"snapshot-id"`
						List string `json:"manifest-list"`
					}
				}
			}
			get(tables+"/"+url.PathEscape(id.Name), &table)
			root := strings.TrimSuffix(table.Metadata.Location, "/") + "/"
			if len(table.Metadata.Snapshots) == 0 && ns == "fieldvalue" {
				continue
			}
			if !strings.HasPrefix(root, origin+tenant+"/") || len(table.Metadata.Snapshots) == 0 {
				t.Fatal("invalid fixture table", id.Name)
			}
			visible := map[string]int64{}
			versions := map[string]string{}
			pages := s3.NewListObjectVersionsPaginator(store, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(strings.TrimPrefix(root, origin))})
			for pages.HasMorePages() {
				page, err := pages.NextPage(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, obj := range page.Versions {
					path := origin + aws.ToString(obj.Key)
					if aws.ToBool(obj.IsLatest) {
						visible[path] = aws.ToInt64(obj.Size)
						versions[path] = aws.ToString(obj.VersionId)
					} else if strings.HasPrefix(path, root+"data/") && strings.HasSuffix(path, ".parquet") {
						hidden++
						hiddenSize += aws.ToInt64(obj.Size)
					}
				}
			}
			seen := map[string]bool{}
			open := func(path string) io.ReadCloser {
				t.Helper()
				if !strings.HasPrefix(path, root+"metadata/") || visible[path] <= 0 || visible[path] > 8<<20 {
					t.Fatal("missing or unexpected metadata", path)
				}
				obj, err := store.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(strings.TrimPrefix(path, origin))})
				if err != nil {
					t.Fatal(err)
				}
				seen[path] = true
				return obj.Body
			}
			// First reference wins. Shared objects count once in the most recent tier.
			type totals struct{ Lists, Manifests, ListBytes, ManifestBytes, PayloadBytes int64 }
			var current, retained, history, detached totals
			phase := &current
			headFiles := map[string]int64{}
			var metadataBytes, otherAvro int64
			pendingMetadata := map[string]bool{}
			var absentHistorical int

			type provenance struct{ history, detached, added bool }
			outside := map[string]*provenance{}
			inspect := func(list string, historical bool) {
				t.Helper()
				if seen[list] {
					return
				}
				// Only after every retained list and manifest has been opened
				// and checked. Prior JSON can still name expired snapshots.
				if historical && visible[list] == 0 {
					seen[list] = true
					absentHistorical++
					return
				}

				phase.Lists++
				phase.ListBytes += visible[list]
				body := open(list)
				manifests, err := iceberg.ReadManifestList(body)
				body.Close()
				if err != nil {
					t.Fatal(err)
				}
				for _, m := range manifests {
					if seen[m.FilePath()] {
						continue
					}
					if historical && visible[m.FilePath()] == 0 {
						seen[m.FilePath()] = true
						absentHistorical++
						continue
					}

					phase.Manifests++
					phase.ManifestBytes += visible[m.FilePath()]
					body := open(m.FilePath())
					// For historical provenance, even a deleted entry is useful.
					entries, err := iceberg.ReadManifest(m, body, !historical)
					body.Close()
					if err != nil {
						t.Fatal(err)
					}
					for _, entry := range entries {
						f := entry.DataFile()
						path := f.FilePath()
						if historical {
							if source := outside[path]; source != nil {
								if phase == &history {
									source.history = true
								} else {
									source.detached = true
									source.added = source.added || entry.Status() == iceberg.EntryStatusADDED
								}
							}
							continue
						}
						if !strings.HasPrefix(path, root+"data/") || visible[path] <= 0 || visible[path] != f.FileSizeBytes() {
							t.Fatal("missing or truncated retained payload", path)
						}
						if !seen[path] {
							if phase == &current {
								headFiles[path] = visible[path]
							}
							phase.PayloadBytes += visible[path]
							files++
							size += visible[path]
							seen[path] = true
						}
					}
				}
			}
			for _, snap := range table.Metadata.Snapshots {
				if snap.ID == table.Metadata.Current {
					inspect(snap.List, false)
				}
			}
			if current.Lists != 1 {
				t.Fatal("fixture has no unique current list")
			}
			if digest.verify(t, table.Metadata.UUID, table.Metadata.Current, root, headFiles, visible, versions) {
				matched[table.Metadata.UUID] = true
			}
			phase = &retained
			for _, snap := range table.Metadata.Snapshots {
				snapshots++
				inspect(snap.List, false)
			}
			for path, n := range visible {
				version, bound := pending[path]
				exact := bound && version == versions[path]
				if seen[path] {
					if exact {
						t.Fatal("pending deletion still referenced by retained snapshot", path)
					}
					continue
				}
				if strings.HasPrefix(path, root+"data/") && strings.HasSuffix(path, ".parquet") {
					outside[path] = &provenance{}
					extra++
					extraSize += n
				}
				if strings.HasPrefix(path, root+"metadata/") && strings.HasSuffix(path, ".avro") {
					outsideAvro++
					outsideAvroSize += n
					if exact {
						pendingAvro++
						pendingAvroBytes += n
						delete(pending, path)
					}
				} else if strings.HasPrefix(path, root+"metadata/") {
					metadataBytes += n
					if exact && strings.HasSuffix(path, ".metadata.json") {
						if path == table.MetadataLocation {
							t.Fatal("pending deletion of current metadata")
						}
						pendingMetadata[path] = true
						pendingJSON++
						pendingJSONBytes += n
						delete(pending, path)
					}
				}
			}
			if !all && len(outside) == 0 {
				continue
			}
			// Distinguish a missed expiration from a possible unpublished write.
			// History can roll off, so absence alone proves neither ownership nor age.
			phase = &history

			var logBytes int64
			for _, prior := range table.Metadata.History {
				if _, bound := pendingMetadata[prior.File]; bound {
					t.Fatal("pending deletion still referenced by metadata log")
				}
				if prior.File == table.MetadataLocation || seen[prior.File] {
					t.Fatal("invalid metadata log entry", prior.File)
				}
				body := open(prior.File)
				logBytes += visible[prior.File]
				var reader io.Reader = body
				if strings.Contains(prior.File, ".gz") {
					gz, err := gzip.NewReader(body)
					if err != nil {
						body.Close()
						t.Fatal(err)
					}
					reader = gz
				}
				var old struct {
					Snapshots []struct {
						List string `json:"manifest-list"`
					}
				}
				err := json.NewDecoder(io.LimitReader(reader, 8<<20)).Decode(&old)
				body.Close()
				if err != nil {
					t.Fatal(err)
				}
				for _, snap := range old.Snapshots {
					inspect(snap.List, true)
				}
			}
			phase = &detached
			for name := range visible {
				if !seen[name] && strings.HasPrefix(name, root+"metadata/") && strings.HasPrefix(path.Base(name), "snap-") && strings.HasSuffix(name, ".avro") {
					inspect(name, true)
				}
			}
			for name, n := range visible {
				if !seen[name] && strings.HasPrefix(name, root+"metadata/") && strings.HasSuffix(name, ".avro") {
					otherAvro += n
				}
			}
			for _, name := range slices.Sorted(maps.Keys(outside)) {
				if version, ok := pending[name]; ok && version == versions[name] {
					pendingBytes += visible[name]
					delete(pending, name)
					continue
				}
				source := outside[name]
				t.Logf("outside_file_bytes=%d found_in_history=%t found_in_detached=%t added_by_detached=%t metadata_log=%d", visible[name], source.history, source.detached, source.added, len(table.Metadata.History))
			}
			headBytes := visible[table.MetadataLocation]
			if headBytes <= 0 {
				t.Fatal("missing current metadata JSON")
			}
			t.Logf("table=%s current=%+v retained=%+v history=%+v detached=%+v other_avro_bytes=%d head_json=%d older_metadata=%d absent_historical_avro=%d log_bytes=%d unlisted_metadata=%d", id.Name, current, retained, history, detached, otherAvro, headBytes, metadataBytes-headBytes, absentHistorical, logBytes, metadataBytes-headBytes-logBytes)
		}
		if listing.Next != "" || !all && count != 3 || files == 0 {
			t.Fatal("incomplete fixture inventory")
		}
		t.Logf("namespace=%s snapshots=%d retained=%d bytes=%d outside=%d outside_bytes=%d hidden=%d hidden_bytes=%d outside_avro=%d outside_avro_bytes=%d", ns, snapshots, files, size, extra, extraSize, hidden, hiddenSize, outsideAvro, outsideAvroSize)
	}
	if len(matched) != len(digest.Cuts) {
		t.Fatal("incomplete digest checkpoint audit")
	}
	if digest.PendingVersions != nil {
		// A delete can finish before its checkpoint. Report discrepancies
		// without assuming an absent object has been durably acknowledged.
		t.Logf("pending_outside=%d pending_bytes=%d pending_avro=%d pending_avro_bytes=%d pending_json=%d pending_json_bytes=%d unmatched_receipts=%d", len(digest.PendingVersions)-len(pending)-pendingAvro-pendingJSON, pendingBytes, pendingAvro, pendingAvroBytes, pendingJSON, pendingJSONBytes, len(pending))
	}
}
