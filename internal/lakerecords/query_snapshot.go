package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

var (
	ErrQueryCut           = errors.New("query cut unavailable or expired")
	ErrQueryVisibility    = errors.New("query cut does not cover completed write")
	ErrQueryTableNotFound = errors.New("catalog table not found")
)

// TableSnapshot comes from trusted catalog configuration, never model input.
// A zero snapshot denotes an empty table, not an instruction to scan latest.
type TableSnapshot struct {
	TableUUID                string `json:"table_uuid"`
	MetadataLocation         string `json:"metadata_location"`
	SnapshotID               int64  `json:"snapshot_id"`
	SchemaSnapshotID         int64  `json:"schema_snapshot_id,omitempty"` // Verified content identity; never a physical read target.
	manifestList             string // Current snapshot's immutable native manifest, never a caller field.
	manifestSnapshot         int64  // Do not reuse after rebinding a loaded head to a historical snapshot.
	parentSnapshotID         int64  // Native ancestry; never inferred from sequence ordering.
	parentKnown              bool
	previousMetadataLocation string
	snapshotCount            int
	lastSequence             int64
	snapshotSequence         int64
	parentSequence           int64
	parentParentSnapshotID   int64
	parentParentKnown        bool
	maintenanceIdentity      string
	maintenanceContent       string
	maintenanceOperation     string
	integerTotals            *integerTotals // private exact-cut metadata, never supplied by the caller
	rawIdentityVerified      bool           // Exact-cut uniqueness receipt from the exclusive publisher.
	rawBulkImport            bool           // Verified initial image was raw Parquet without inline projections.
	projections              []scalarProjection
	projectionArtifact       *projectionArtifact
	fieldContracts           *queryspec.PreparedFieldContracts
	publication              *queryspec.PreparedPublication
	rangeDirectory           bool // Server-owned, reloaded for each protected execution.
	rangeDirectoryBits       int  // Zero for globally disjoint ranges; otherwise sealed SHA256 low bits.
	selection                *queryspec.RecordSelection
	selectionIDs             []string                  // execution-local; nil means no restriction
	artifactFilesVariable    string                    // Private execution-local engine variable, never serialized.
	artifactFileSelections   []projectionFileSelection // Protected ID-to-file association, execution only.
	maintenanceDataFiles     string                    // Optional scheduling hint, never query evidence.
	recordCountSnapshot      int64                     // The native summary's exact snapshot, not a later rebound cut.
	recordCountUpperBound    int64                     // Physical rows (including deleted rows); planning hint only.
	registrationOperation    string                    // Native existing-page commit binding; not a model field.
	registrationProof        string
	registrationMarker       string
	registrationLocation     string
}

// LoadTableSnapshot must support concurrent calls and honor cancellation.
// Capture loads at most two table pointers concurrently, after registering the
// entire vector's retention intent and before finalizing any snapshot pins.
type LoadTableSnapshot func(context.Context, string) (TableSnapshot, error)

// RESTSnapshotLoader reads only the catalog's current published table pointer.
// tablesURL is the trusted configured REST /namespaces/<namespace>/tables URL.
// Auth belongs in the supplied client's transport. Responses/requests are bounded;
// there is no warehouse enumeration, metadata history selection or custom commit.
func RESTSnapshotLoader(client *http.Client, tablesURL string) (LoadTableSnapshot, error) {
	u, err := url.Parse(tablesURL)
	if err != nil || client == nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, ErrQueryCut
	}
	return func(ctx context.Context, table string) (TableSnapshot, error) {
		if !identifier.MatchString(table) {
			return TableSnapshot{}, ErrQueryCut
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(tablesURL, "/")+"/"+table, nil)
		if err != nil {
			return TableSnapshot{}, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return TableSnapshot{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			return TableSnapshot{}, errors.Join(ErrQueryCut, ErrQueryTableNotFound)
		}
		if resp.StatusCode != http.StatusOK {
			return TableSnapshot{}, fmt.Errorf("%w: catalog HTTP %d", ErrQueryCut, resp.StatusCode)
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
		if err != nil {
			return TableSnapshot{}, err
		}
		if len(b) > 8<<20 {
			return TableSnapshot{}, ErrQueryCut
		}
		var doc struct {
			Location string `json:"metadata-location"`
			Metadata struct {
				Location     string `json:"location"`
				UUID         string `json:"table-uuid"`
				Format       int    `json:"format-version"`
				Current      *int64 `json:"current-snapshot-id"`
				LastSequence int64  `json:"last-sequence-number"`
				MetadataLog  []struct {
					File string `json:"metadata-file"`
				} `json:"metadata-log"`
				Properties map[string]string `json:"properties"`
				Schemas    []struct {
					ID     int `json:"schema-id"`
					Fields []struct {
						Name string          `json:"name"`
						Type json.RawMessage `json:"type"`
					} `json:"fields"`
				} `json:"schemas"`
				Snapshots []struct {
					ID       int64  `json:"snapshot-id"`
					Manifest string `json:"manifest-list"`
					Sequence int64  `json:"sequence-number"`
					Parent   *int64 `json:"parent-snapshot-id"`
					Schema   *int   `json:"schema-id"`
					Summary  struct {
						DataFiles             string `json:"total-data-files"`
						Records               string `json:"total-records"`
						MaintenanceIdentity   string `json:"jsonstorage.maintenance.record-identity"`
						MaintenanceContent    string `json:"jsonstorage.maintenance.record-content"`
						MaintenanceOperation  string `json:"jsonstorage.maintenance.operation"`
						RegistrationOperation string `json:"jsonstorage.bulk.operation"`
						RegistrationProof     string `json:"jsonstorage.bulk.existing-page-proof"`
					} `json:"summary"`
				} `json:"snapshots"`
			} `json:"metadata"`
		}
		if json.Unmarshal(b, &doc) != nil || doc.Metadata.Format != 2 {
			return TableSnapshot{}, ErrQueryCut
		}
		s := TableSnapshot{TableUUID: doc.Metadata.UUID, MetadataLocation: doc.Location}
		s.lastSequence = doc.Metadata.LastSequence
		s.snapshotCount = len(doc.Metadata.Snapshots)
		if n := len(doc.Metadata.MetadataLog); n > 0 {
			s.previousMetadataLocation = doc.Metadata.MetadataLog[n-1].File
		}
		s.registrationMarker = doc.Metadata.Properties["comment"]
		s.registrationLocation = doc.Metadata.Location
		if doc.Metadata.Current != nil && *doc.Metadata.Current == 0 {
			return TableSnapshot{}, ErrQueryCut
		}
		if doc.Metadata.Current != nil && *doc.Metadata.Current != -1 {
			s.SnapshotID = *doc.Metadata.Current
		}
		found := false
		var snapshotSchema *int
		for _, snap := range doc.Metadata.Snapshots {
			if snap.ID == s.SnapshotID {
				if found || snap.Parent != nil && (*snap.Parent <= 0 || *snap.Parent == snap.ID) {
					return TableSnapshot{}, ErrQueryCut
				}
				found = true
				s.manifestList, s.manifestSnapshot = snap.Manifest, snap.ID
				s.parentKnown = true
				s.snapshotSequence = snap.Sequence
				if snap.Parent != nil {
					s.parentSnapshotID = *snap.Parent
				}
				snapshotSchema = snap.Schema
				s.maintenanceDataFiles = snap.Summary.DataFiles
				if count, parseErr := strconv.ParseInt(snap.Summary.Records, 10, 64); parseErr == nil && count >= 0 {
					s.recordCountSnapshot, s.recordCountUpperBound = snap.ID, count
				}
				s.maintenanceIdentity = snap.Summary.MaintenanceIdentity
				s.maintenanceContent = snap.Summary.MaintenanceContent
				s.maintenanceOperation = snap.Summary.MaintenanceOperation
				s.registrationOperation = snap.Summary.RegistrationOperation
				s.registrationProof = snap.Summary.RegistrationProof
			}
		}
		for _, snap := range doc.Metadata.Snapshots {
			if snap.ID == s.parentSnapshotID && snap.ID > 0 {
				if s.parentParentKnown || snap.Parent != nil && (*snap.Parent <= 0 || *snap.Parent == snap.ID) {
					return TableSnapshot{}, ErrQueryCut
				}
				s.parentParentKnown = true
				s.parentSequence = snap.Sequence
				if snap.Parent != nil {
					s.parentParentSnapshotID = *snap.Parent
				}
			}
		}
		if (s.SnapshotID == 0 && len(doc.Metadata.Snapshots) != 0) || (s.SnapshotID != 0 && !found) || !validSnapshot(s) {
			return TableSnapshot{}, ErrQueryCut
		}
		layout, err := decodeProjections(doc.Metadata.Properties[projectionProperty])
		if err != nil {
			return TableSnapshot{}, err
		}
		// A schema-only commit does not advance the data snapshot. Never bind
		// future columns to the old snapshot merely because the property is newer.
		if snapshotSchema != nil {
			for _, schema := range doc.Metadata.Schemas {
				if schema.ID == *snapshotSchema {
					types := map[string]string{}
					for _, f := range schema.Fields {
						var typ string
						_ = json.Unmarshal(f.Type, &typ)
						types[f.Name] = typ
					}
					for _, p := range layout {
						_, v := types[p.Alias]
						_, st := types[p.Alias+"_s"]
						_, h := types[p.Alias+"_h"]
						if !v && !st && !h {
							continue
						}
						want := map[string]string{"string": "string", "integer": "long", "boolean": "boolean"}[p.Type]
						if p.Type == subtreeProjectionType {
							want = "string"
						}
						if types[p.Alias] != want || types[p.Alias+"_s"] != "int" || types[p.Alias+"_h"] != "string" {
							return TableSnapshot{}, ErrEvidence
						}
						s.projections = append(s.projections, p)
					}
				}
			}
		}
		return s, nil
	}, nil
}

func validSnapshot(s TableSnapshot) bool {
	u, err := url.Parse(s.MetadataLocation)
	return err == nil && u.Scheme == "s3" && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && strings.HasSuffix(u.Path, ".metadata.json") && len(s.MetadataLocation) <= 8192 && len(s.TableUUID) == 36 && s.SnapshotID >= 0 && s.SchemaSnapshotID >= 0 && (s.SnapshotID != 0 || s.SchemaSnapshotID == 0)
}

type QueryReader struct {
	publishedFieldContracts bool
	postingReader           *FieldValueLakeReader
	admission               *Admission
	open                    OpenDB
	load                    LoadTableSnapshot
	rawBaseline             bool
	session                 *querySession
	protectCuts             bool
	lifetime                queryLifetime
	owner                   *queryOwner
	visibility              visibilityProofs
	schemaObservations      schemaObservationCache
}

// RawBaseline disables physical optimization for qualification comparisons;
// it cannot change the logical plan, visibility cut or exact-result contract.
type QueryReaderOptions struct {
	// PostingLoad resolves the separate field-value catalog namespace. Nil
	// leaves the optional selective lookup disabled (never use the raw loader).
	PostingLoad LoadTableSnapshot
	// UsePublishedFieldContracts requires exclusive publisher ownership and
	// separately enforced read-only execution identities. Never request-controlled.
	// Complete source publication plus selected-field evidence also authorizes
	// omission of foreground integrity/coverage audits under execution protection.
	UsePublishedFieldContracts bool
	// Open supplies a separate execution connection (for example read-only bucket
	// credentials). Nil preserves the guarded compatibility profile. Never used
	// by ingestion, projection publishers or maintenance.
	Open        OpenDB
	RawBaseline bool
	// ReuseEngine owns at most one serial engine. Call Close when finished.
	ReuseEngine bool
	// ProtectCuts registers bounded durable retention exclusions. Requires Init.
	// Call Close to retire local reader ownership, even without ReuseEngine.
	// Expiry/physical deletion remain disabled pending cleanup qualification.
	ProtectCuts bool
}

func NewQueryReader(a *Admission, load LoadTableSnapshot, options ...QueryReaderOptions) (*QueryReader, error) {
	if a == nil || a.store == nil || load == nil || len(options) > 1 {
		return nil, ErrQueryCut
	}
	r := &QueryReader{admission: a, load: load, open: a.store.open}
	if len(options) == 1 {
		if options[0].UsePublishedFieldContracts && (!options[0].ProtectCuts || a.control == nil) {
			return nil, ErrQueryCut
		}
		r.publishedFieldContracts = options[0].UsePublishedFieldContracts
		if options[0].Open != nil {
			r.open = options[0].Open
		}
		if options[0].PostingLoad != nil && options[0].UsePublishedFieldContracts {
			var err error
			r.postingReader, err = NewFieldValueLakeReader(a, r.open, options[0].PostingLoad)
			if err != nil {
				return nil, err
			}
		}
		r.rawBaseline = options[0].RawBaseline
		r.protectCuts = options[0].ProtectCuts
		if options[0].ReuseEngine {
			r.session = &querySession{gate: make(chan struct{}, 1)}
		}
	}
	if r.protectCuts {
		id, err := protectionToken()
		if err != nil {
			return nil, err
		}
		r.owner = &queryOwner{id: id}
	}
	return r, nil
}

// QueryCut is immutable to callers and cannot be deserialized from model output.
// It is a bounded read vector, NOT a cross-collection transaction. Only trusted
// durable cursor/refresh state can restore it on another reader; no client deserialization.
// ProtectCuts adds durable read-side exclusions, not permission to expire files.
// A missing file fails closed.
type QueryCut struct {
	reader            *QueryReader
	tenant            string
	tables            map[string]TableSnapshot
	restoredCursor    bool              // Keep the original pin binding even if preparation finishes after capture.
	artifactLocations map[string]string // Exact immutable sidecars protected by the durable pin.
	until             time.Time
	pin               string
	refresh           *schemacatalog.RefreshWork  // Job retention; finite, fenced attempt execution.
	projectionWork    *projectionArtifactWork     // Typed-job retention; current attempt required for new execution.
	projectedReady    map[string]bool             // Execution-local, established on this exact cut.
	projectionStages  map[string]string           // Private compact stages prepared while selecting the path.
	visibilityMinimum map[string]map[string]int64 // Direct execution only. Never serialized into a retained cut.
}

type QuerySnapshot struct {
	Collection string `json:"collection"`
	TableSnapshot
}

func (c QueryCut) Snapshots() []QuerySnapshot {
	out := make([]QuerySnapshot, 0, len(c.tables))
	for name, s := range c.tables {
		s.projections = queryspec.CloneProjectionLayout(s.projections)
		out = append(out, QuerySnapshot{name, s})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Collection < out[j].Collection })
	return out
}

// ReadAfter refers to a retained durable receipt. Pending/expired-without-receipt
// operations cannot be asserted visible. Newer physical revisions satisfy it,
// including tombstones; a no-op's logical revision is NOT its physical minimum.
type ReadAfter struct {
	Key         jsonprofile.RecordKey
	OperationID string
}

func (r *QueryReader) Capture(ctx context.Context, tenant string, collections []string, after []ReadAfter) (result QueryCut, resultErr error) {
	return r.capture(ctx, tenant, collections, after, false)
}

func (r *QueryReader) capture(ctx context.Context, tenant string, collections []string, after []ReadAfter, verifyDuringExecution bool) (result QueryCut, resultErr error) {
	return r.captureFrom(ctx, tenant, collections, after, verifyDuringExecution, nil)
}

func (r *QueryReader) captureFrom(ctx context.Context, tenant string, collections []string, after []ReadAfter, verifyDuringExecution bool, parents map[string]*QueryCut) (result QueryCut, resultErr error) {
	if err := r.lifetime.enter(); err != nil {
		return QueryCut{}, err
	}
	defer r.lifetime.active.Done()
	if len(collections) < 1 || len(collections) > queryspec.MaxTreeCollections || len(after) > MaxBatchRecords {
		return QueryCut{}, ErrQueryCut
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	c := QueryCut{reader: r, tenant: tenant, tables: map[string]TableSnapshot{}, until: time.Now().Add(time.Minute)}
	for _, name := range collections {
		key := jsonprofile.Collection{TenantID: tenant, CollectionID: name}
		if key.Validate() != nil {
			return QueryCut{}, ErrQueryCut
		}
		if _, duplicate := c.tables[name]; duplicate {
			return QueryCut{}, ErrQueryCut
		}
		c.tables[name] = TableSnapshot{}
	}
	minimum := map[string]map[string]int64{}
	if r.protectCuts {
		defer func() {
			if resultErr != nil && c.pin != "" {
				resultErr = errors.Join(resultErr, r.ReleaseCut(context.Background(), c))
			}
		}()
		if err := r.registerCut(ctx, &c, parents); err != nil {
			return QueryCut{}, err
		}
	}
	for _, a := range after {
		if _, ok := c.tables[a.Key.CollectionID]; !ok || a.Key.TenantID != tenant {
			return QueryCut{}, ErrQueryVisibility
		}
	}
	receiptDone := queryPhase(ctx, "visibility_receipts", -1)
	receipts, err := r.admission.readAfterReceipts(ctx, after)
	receiptDone()
	if err != nil {
		return QueryCut{}, err
	}
	for i, a := range after {
		receipt := receipts[i]
		if !receipt.Complete || receipt.PayloadRevision < 1 {
			return QueryCut{}, ErrQueryVisibility
		}
		if minimum[a.Key.CollectionID] == nil {
			minimum[a.Key.CollectionID] = map[string]int64{}
		}
		if minimum[a.Key.CollectionID][a.Key.RecordID] < receipt.PayloadRevision {
			minimum[a.Key.CollectionID][a.Key.RecordID] = receipt.PayloadRevision
		}
	}
	snapshotDone := queryPhase(ctx, "visibility_snapshots", -1)
	if parents == nil {
		err = r.loadCutSnapshots(ctx, &c, collections)
	} else if !r.protectCuts {
		err = ErrQueryCut
	}
	snapshotDone()
	if err != nil {
		return QueryCut{}, err
	}
	if r.protectCuts {
		if err := r.finalizeCut(ctx, c); err != nil {
			return QueryCut{}, err
		}
	}
	if len(minimum) > 0 && verifyDuringExecution {
		c.visibilityMinimum = minimum
	} else if len(minimum) > 0 {
		use, err := r.beginCutExecution(ctx, c)
		if err != nil {
			return QueryCut{}, err
		}
		defer func() {
			if e := r.finishCutExecution(c, use); e != nil {
				result = QueryCut{}
				resultErr = errors.Join(resultErr, e)
			}
		}()
		if err := r.verifyReadAfter(ctx, c, minimum); err != nil {
			return QueryCut{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return QueryCut{}, err
	}
	if time.Now().After(c.until) {
		return QueryCut{}, ErrQueryCut
	}
	return c, nil
}
