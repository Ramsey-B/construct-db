package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// CollectionAPI is the lake implementation of the public workflow's semantic
// ports. Construction does not start workers or replace the legacy API.
type CollectionAPI struct {
	admission       *Admission
	reader          *QueryReader
	executor        QueryExecutor
	repo            schemacatalog.Catalog
	automaticScopes []schemacatalog.IdentityScope
	inferredPolicy  *schemacatalog.InferredPolicy
	compoundPolicy  *schemacatalog.CompoundRefinementPolicy
	validationWork  *schemacatalog.ValidationWork
	fieldValues     fieldvalue.Reader
}

// QueryExecutor changes foreground execution only. Capture, schema discovery,
// authority and signed cursor retention remain owned by the shared API/reader.
type QueryExecutor interface {
	Execute(context.Context, QueryCut, QueryCatalog, QueryPlan, QueryLimits) (QueryResult, error)
	ExecuteRecordPage(context.Context, QueryCut, QueryCatalog, QueryPlan, queryspec.RecordPageRequest) (QueryRecordPage, error)
}

func (a *CollectionAPI) WithQueryExecutor(executor QueryExecutor) (*CollectionAPI, error) {
	if executor == nil {
		return nil, collectionapi.ErrInvalid
	}
	copy := *a
	copy.executor = executor
	return &copy, nil
}

func (a *CollectionAPI) queryExecutor() QueryExecutor {
	if a.executor != nil {
		return a.executor
	}
	return a.reader
}

var _ QueryExecutor = (*QueryReader)(nil)
var _ QueryExecutor = (*TrinoQueryReader)(nil)

// WithFieldValueReader enables the rebuildable occurrence index as a preferred
// evidence source. Validation still falls back to protected authoritative JSON
// scans when coverage is absent, stale or the relationship shape is unsupported.
func (a *CollectionAPI) WithFieldValueReader(reader fieldvalue.Reader) (*CollectionAPI, error) {
	if reader == nil {
		return nil, collectionapi.ErrInvalid
	}
	copy := *a
	copy.fieldValues = reader
	return &copy, nil
}

// WithInferredRelationships enables a versioned, evaluated host policy. No
// per-pair declarations are required. Nil retains the existing deployment policy.
func (a *CollectionAPI) WithInferredRelationships(policy *schemacatalog.InferredPolicy) (*CollectionAPI, error) {
	copy := *a
	copy.inferredPolicy = nil
	copy.compoundPolicy = nil
	if policy != nil {
		if policy.Validate() != nil {
			return nil, collectionapi.ErrInvalid
		}
		p := *policy
		copy.inferredPolicy = &p
		compound := schemacatalog.DefaultCompoundRefinementPolicy()
		if compound.Validate() != nil {
			return nil, collectionapi.ErrInvalid
		}
		copy.compoundPolicy = &compound
	}
	return &copy, nil
}

func NewCollectionAPI(a *Admission, r *QueryReader, repo schemacatalog.Catalog) (*CollectionAPI, error) {
	if a == nil || r == nil || r.admission != a || !r.protectCuts || repo == nil {
		return nil, errors.New("protected collection API dependencies required")
	}
	return &CollectionAPI{admission: a, reader: r, repo: repo, validationWork: schemacatalog.NewValidationWork()}, nil
}

// Immutable host configuration; deep copy prevents a caller changing authority
// while requests are executing. Nil scopes leave automatic execution disabled.
func (a *CollectionAPI) WithAutomaticRelationships(scopes []schemacatalog.IdentityScope) (*CollectionAPI, error) {
	if schemacatalog.ValidateIdentityScopes(scopes) != nil {
		return nil, collectionapi.ErrInvalid
	}
	b, e := json.Marshal(scopes)
	if e != nil {
		return nil, e
	}
	copy := *a
	if e = json.Unmarshal(b, &copy.automaticScopes); e != nil {
		return nil, e
	}
	return &copy, nil
}

// RunWorkers owns automatic publication and schema catch-up together. The host
// runs it alongside HTTP serving and cancels it before closing readers/control.
// No request endpoint triggers inference and no default deployment is changed.
func (a *CollectionAPI) RunWorkers(ctx context.Context, limits jsonprofile.Limits, interval time.Duration, onError func(error)) (resultErr error) {
	return a.RunWorkersWithSchemaTimeout(ctx, limits, interval, 45*time.Second, onError)
}

func (a *CollectionAPI) RunWorkersWithSchemaTimeout(ctx context.Context, limits jsonprofile.Limits, interval, schemaTimeout time.Duration, onError func(error)) (resultErr error) {
	if interval < 10*time.Millisecond || interval > time.Minute {
		return collectionapi.ErrInvalid
	}
	// Independent preparation queues must not serialize on one native engine.
	// Each role retains one bounded session; all use the existing process guard.
	schemaReader, projectionReader, err := a.newPreparationReaders()
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, schemaReader.Close(), projectionReader.Close()) }()
	source, err := NewSchemaSource(schemaReader)
	if err != nil {
		return err
	}
	source, err = source.WithStepTimeout(schemaTimeout)
	if err != nil {
		return err
	}
	schema, err := schemacatalog.New(source, a.repo, limits)
	if err != nil {
		return err
	}
	schema, err = schema.WithWorkTimeout(schemaTimeout)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 5)
	go func() { done <- a.admission.Run(ctx, interval, onError) }()
	go func() { done <- a.admission.RunProjectionArtifacts(ctx, projectionReader, interval, onError) }()
	go func() {
		done <- schema.Run(ctx, interval, func(_ jsonprofile.Collection, err error) {
			if onError != nil {
				onError(err)
			}
		})
	}()
	go func() { done <- a.runValidationWarmup(ctx, onError) }()
	go func() { done <- a.runRecordCursorCleanup(ctx, onError) }()
	first := <-done
	cancel()
	return errors.Join(first, <-done, <-done, <-done, <-done)
}

// Creation is all-or-nothing; callers drain workers before closing both readers.
func (a *CollectionAPI) newPreparationReaders() (*QueryReader, *QueryReader, error) {
	schema, err := a.newBackgroundReader()
	if err != nil {
		return nil, nil, err
	}
	projection, err := a.newBackgroundReader()
	if err != nil {
		return nil, nil, errors.Join(err, schema.Close())
	}
	return schema, projection, nil
}

// Every engine in a supervised host must retain the same process guard. Plain
// in-process hosts continue to own and drain their independent reader lifetimes.
func (a *CollectionAPI) newBackgroundReader() (*QueryReader, error) {
	options := QueryReaderOptions{ProtectCuts: true, ReuseEngine: true}
	if owner := a.reader.owner; owner != nil && owner.external {
		return NewProcessQueryReader(a.admission, a.reader.load, owner.id, options)
	}
	return NewQueryReader(a.admission, a.reader.load, options)
}
func (a *CollectionAPI) Issue(ctx context.Context, k jsonprofile.RecordKey) (string, error) {
	if _, err := k.Encoding(); err != nil {
		return "", collectionapi.ErrInvalid
	}
	if err := a.known(ctx, k.Collection); errors.Is(err, collectionapi.ErrMissing) {
		if err = a.admission.store.EnsureCollection(ctx, k.Collection); err != nil {
			return "", apiError(err)
		}
	} else if err != nil {
		return "", apiError(err)
	}
	op, err := a.admission.IssueOperation(ctx, k)
	return op, apiError(err)
}
func publicReceipt(op string, r Receipt) collectionapi.Receipt {
	return collectionapi.Receipt{OperationID: op, Revision: r.Revision, Published: r.Complete, ExpiresAt: r.ExpiresAt}
}
func (a *CollectionAPI) Write(ctx context.Context, k jsonprofile.RecordKey, op string, raw []byte, deleted bool) (collectionapi.Receipt, error) {
	rows, err := a.admission.Submit(ctx, []Write{{Key: k, OperationID: op, Raw: raw, Delete: deleted}})
	if err != nil {
		return collectionapi.Receipt{}, apiError(err)
	}
	return publicReceipt(op, rows[0]), nil
}
func (a *CollectionAPI) Receipt(ctx context.Context, k jsonprofile.RecordKey, op string) (collectionapi.Receipt, error) {
	r, err := a.admission.Receipt(ctx, k, op)
	return publicReceipt(op, r), apiError(err)
}
func (a *CollectionAPI) known(ctx context.Context, c jsonprofile.Collection) error {
	if c.Validate() != nil {
		return collectionapi.ErrInvalid
	}
	var found bool
	err := a.admission.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 AND tenant=$3 AND collection=$4)`, a.admission.namespace, scopeKey(c), c.TenantID, c.CollectionID).Scan(&found)
	if err != nil {
		return err
	}
	if !found {
		return collectionapi.ErrMissing
	}
	return nil
}
func (a *CollectionAPI) capture(ctx context.Context, c jsonprofile.Collection, after []collectionapi.After) (QueryCut, error) {
	return a.captureCollection(ctx, c, after, false)
}

func (a *CollectionAPI) captureCollection(ctx context.Context, c jsonprofile.Collection, after []collectionapi.After, verifyDuringExecution bool) (QueryCut, error) {
	if err := a.known(ctx, c); err != nil {
		return QueryCut{}, err
	}
	refs := singleReadAfter(c, after)
	cut, err := a.reader.capture(ctx, c.TenantID, []string{c.CollectionID}, refs, verifyDuringExecution)
	return cut, apiError(err)
}
func (a *CollectionAPI) release(cut QueryCut) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return a.reader.ReleaseCut(ctx, cut)
}
func (a *CollectionAPI) PublishedSchema(ctx context.Context, c jsonprofile.Collection) (collectionapi.Schema, error) {
	g, err := a.repo.Header(ctx, c)
	if errors.Is(err, schemacatalog.ErrNotFound) {
		return collectionapi.Schema{State: "missing"}, nil
	}
	if err != nil {
		return collectionapi.Schema{}, apiError(err)
	}
	state := "ready"
	if g.Require(g.Profile.Source) != nil {
		state = "incomplete"
	}
	return collectionapi.Schema{State: state, Generation: g.Revision,
		Source: g.Profile.Source.Snapshot, CatalogSource: g.Profile.Source.Snapshot,
		Complete: g.Profile.Complete, RecordsSeen: g.Profile.RecordsSeen,
		RecordsProfiled: g.Profile.RecordsProfiled, Reasons: g.Profile.Reasons}, nil
}

func (a *CollectionAPI) Schema(ctx context.Context, c jsonprofile.Collection, after []collectionapi.After) (out collectionapi.Schema, resultErr error) {
	if err := a.known(ctx, c); err != nil {
		return out, err
	}
	id, err := a.reader.observeSchemaIdentity(ctx, c)
	if err != nil {
		return out, apiError(err)
	}
	g, err := a.repo.Header(ctx, c)
	missing := errors.Is(err, schemacatalog.ErrNotFound)
	if err != nil && !missing {
		return out, apiError(err)
	}
	render := func(source jsonprofile.Source) collectionapi.Schema {
		result := collectionapi.Schema{Source: source.Snapshot, Generation: g.Revision,
			CatalogSource: g.Profile.Source.Snapshot, RecordsSeen: g.Profile.RecordsSeen,
			RecordsProfiled: g.Profile.RecordsProfiled, Complete: g.Profile.Complete, Reasons: g.Profile.Reasons}
		switch {
		case missing:
			result.State = "missing"
		case g.Profile.Source != source:
			result.State = "stale"
		case g.Require(source) != nil:
			result.State = "incomplete"
		default:
			result.State = "ready"
		}
		return result
	}
	out = render(id)
	if len(after) == 0 {
		return out, nil
	}
	if out.State != "ready" {
		// Refuse an after-bound answer until metadata is ready. Check receipts
		// afresh, but do not repeatedly pin/scan records while inference catches
		// up. Every successful after-bound answer uses protected capture below.
		refs := make([]ReadAfter, len(after))
		for i, ref := range after {
			refs[i] = ReadAfter{Key: jsonprofile.RecordKey{Collection: c, RecordID: ref.RecordID}, OperationID: ref.OperationID}
		}
		receipts, err := a.admission.readAfterReceipts(ctx, refs)
		if err != nil {
			return collectionapi.Schema{}, apiError(err)
		}
		for _, receipt := range receipts {
			if !receipt.Complete || receipt.PayloadRevision < 1 {
				return collectionapi.Schema{}, apiError(ErrQueryVisibility)
			}
		}
		return collectionapi.Schema{}, collectionapi.ErrNotReady
	}
	cut, err := a.capture(ctx, c, after)
	if err != nil {
		return collectionapi.Schema{}, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.Schema{}
		}
	}()
	id, err = cut.SchemaIdentity(c.CollectionID)
	if err != nil {
		return collectionapi.Schema{}, apiError(err)
	}
	return render(id), nil
}

func (a *CollectionAPI) Fields(ctx context.Context, c jsonprofile.Collection, in collectionapi.FieldSearch) (collectionapi.FieldPage, error) {
	if in.Generation < 1 || in.Limit < 1 || in.Limit > 100 {
		return collectionapi.FieldPage{}, collectionapi.ErrInvalid
	}
	page, err := a.repo.Search(ctx, c, schemacatalog.Search{Revision: in.Generation, AfterPath: in.AfterPath, Limit: in.Limit, Text: in.Text, Type: in.Type})
	if err != nil {
		return collectionapi.FieldPage{}, apiError(err)
	}
	g := page.Header
	page.Fields = append([]jsonprofile.Field{}, page.Fields...)
	for i := range page.Fields {
		page.Fields[i].Examples = nil
		page.Fields[i].Domain = nil
	}
	return collectionapi.FieldPage{Generation: g.Revision, Source: g.Profile.Source.Snapshot, CoverageComplete: g.Profile.Complete, Fields: page.Fields, NextPath: page.NextPath}, nil
}

func (a *CollectionAPI) CurrentSchemaFields(ctx context.Context, c jsonprofile.Collection, limit int) (collectionapi.Schema, collectionapi.FieldPage, error) {
	reader, ok := a.repo.(schemacatalog.CurrentSearchReader)
	if !ok {
		return collectionapi.Schema{}, collectionapi.FieldPage{}, collectionapi.ErrUnsupported
	}
	if limit < 1 || limit > 100 {
		return collectionapi.Schema{}, collectionapi.FieldPage{}, collectionapi.ErrInvalid
	}
	page, err := reader.SearchCurrent(ctx, c, schemacatalog.Search{Limit: limit})
	if err != nil {
		return collectionapi.Schema{}, collectionapi.FieldPage{}, apiError(err)
	}
	g := page.Header
	state := "ready"
	if g.Require(g.Profile.Source) != nil {
		state = "incomplete"
	}
	header := collectionapi.Schema{State: state, Generation: g.Revision,
		Source: g.Profile.Source.Snapshot, CatalogSource: g.Profile.Source.Snapshot,
		Complete: g.Profile.Complete, RecordsSeen: g.Profile.RecordsSeen,
		RecordsProfiled: g.Profile.RecordsProfiled, Reasons: g.Profile.Reasons}
	fields := append([]jsonprofile.Field(nil), page.Fields...)
	for i := range fields {
		fields[i].Examples = nil
		fields[i].Domain = nil
	}
	return header, collectionapi.FieldPage{Generation: g.Revision,
		Source: g.Profile.Source.Snapshot, CoverageComplete: g.Profile.Complete,
		Fields: fields, NextPath: page.NextPath}, nil
}

// FieldsAnyText uses one generation-pinned metadata union query, never raw data.
func (a *CollectionAPI) FieldsAnyText(ctx context.Context, c jsonprofile.Collection, generation int64, terms []string, limit int) (collectionapi.FieldPage, error) {
	if len(terms) < 1 {
		return collectionapi.FieldPage{}, collectionapi.ErrInvalid
	}
	page, err := a.repo.Search(ctx, c, schemacatalog.Search{Revision: generation, Limit: limit, AnyText: terms})
	if err != nil {
		return collectionapi.FieldPage{}, apiError(err)
	}
	fields := append([]jsonprofile.Field{}, page.Fields...)
	for i := range fields {
		fields[i].Examples = nil
		fields[i].Domain = nil
	}
	return collectionapi.FieldPage{Generation: page.Header.Revision, Source: page.Header.Profile.Source.Snapshot, CoverageComplete: page.Header.Profile.Complete, Fields: fields, NextPath: page.NextPath}, nil
}

func (a *CollectionAPI) FieldsByID(ctx context.Context, c jsonprofile.Collection, generation int64, ids []string) (collectionapi.FieldPage, error) {
	if generation < 1 || len(ids) < 1 || len(ids) > 32 {
		return collectionapi.FieldPage{}, collectionapi.ErrInvalid
	}
	g, err := a.repo.Lookup(ctx, c, generation, ids)
	if err != nil {
		return collectionapi.FieldPage{}, apiError(err)
	}
	fields := append([]jsonprofile.Field(nil), g.Profile.Fields...)
	if len(fields) != len(ids) {
		return collectionapi.FieldPage{}, collectionapi.ErrConflict
	}
	for i := range fields {
		fields[i].Examples = nil
		fields[i].Domain = nil
	}
	return collectionapi.FieldPage{
		Generation: g.Revision, Source: g.Profile.Source.Snapshot,
		CoverageComplete: g.Profile.Complete, Fields: fields,
	}, nil
}

// CurrentFieldsByID uses the catalog reader's revision=0 contract: PostgreSQL
// captures one current header and its exact fields in the same repeatable-read
// transaction. Question compatibility checks use this instead of racing a
// separate PublishedSchema read against a current-only field lookup.
func (a *CollectionAPI) CurrentFieldsByID(ctx context.Context, c jsonprofile.Collection, ids []string) (collectionapi.FieldPage, error) {
	if len(ids) < 1 || len(ids) > 32 {
		return collectionapi.FieldPage{}, collectionapi.ErrInvalid
	}
	g, err := a.repo.Lookup(ctx, c, 0, ids)
	if err != nil {
		return collectionapi.FieldPage{}, apiError(err)
	}
	fields := append([]jsonprofile.Field(nil), g.Profile.Fields...)
	if len(fields) != len(ids) {
		return collectionapi.FieldPage{}, collectionapi.ErrConflict
	}
	for i := range fields {
		fields[i].Examples = nil
		fields[i].Domain = nil
	}
	return collectionapi.FieldPage{
		Generation: g.Revision, Source: g.Profile.Source.Snapshot,
		CoverageComplete: g.Profile.Complete, Fields: fields,
	}, nil
}

func (a *CollectionAPI) FieldChildren(ctx context.Context, c jsonprofile.Collection, search schemacatalog.ChildSearch) (schemacatalog.ChildPage, error) {
	reader, ok := a.repo.(schemacatalog.FieldTreeReader)
	if !ok {
		return schemacatalog.ChildPage{}, collectionapi.ErrUnsupported
	}
	page, err := reader.Children(ctx, c, search)
	if err != nil {
		return schemacatalog.ChildPage{}, apiError(err)
	}
	return page, nil
}

// FieldByID uses the existing indexed metadata reader, not a raw-data scan.
func (a *CollectionAPI) FieldByID(ctx context.Context, c jsonprofile.Collection, generation int64, id string) (collectionapi.FieldPage, error) {
	if generation < 1 || schemacatalog.ValidateLookup(generation, []string{id}) != nil {
		return collectionapi.FieldPage{}, collectionapi.ErrInvalid
	}
	g, err := a.repo.Lookup(ctx, c, generation, []string{id})
	if errors.Is(err, schemacatalog.ErrField) {
		return collectionapi.FieldPage{}, collectionapi.ErrMissing
	}
	if err != nil {
		return collectionapi.FieldPage{}, apiError(err)
	}
	fields := append([]jsonprofile.Field{}, g.Profile.Fields...)
	for i := range fields {
		fields[i].Examples = nil
		fields[i].Domain = nil
	}
	return collectionapi.FieldPage{Generation: g.Revision, Source: g.Profile.Source.Snapshot, CoverageComplete: g.Profile.Complete, Fields: fields}, nil
}

var _ collectionapi.FieldLookup = (*CollectionAPI)(nil)
var _ collectionapi.FieldTreeLookup = (*CollectionAPI)(nil)

// Examples reads one indexed field, never scans raw records. The host must gate
// exposure separately. A captured current cut must match the complete catalog;
// stale examples cannot be passed off as evidence from the replacement/deletion.
func (a *CollectionAPI) Examples(ctx context.Context, c jsonprofile.Collection, field string, generation int64) (out collectionapi.ExampleResult, resultErr error) {
	if generation < 1 || schemacatalog.ValidateLookup(generation, []string{field}) != nil {
		return out, collectionapi.ErrInvalid
	}
	cut, err := a.capture(ctx, c, nil)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.ExampleResult{}
		}
	}()
	g, err := a.repo.Lookup(ctx, c, generation, []string{field})
	if err != nil {
		return out, apiError(err)
	}
	id, err := cut.SchemaIdentity(c.CollectionID)
	if err != nil {
		return out, apiError(err)
	}
	if g.Revision != generation {
		return out, collectionapi.ErrConflict
	}
	if g.Require(id) != nil || len(g.Profile.Fields) != 1 || g.Profile.Fields[0].ID != field ||
		g.Profile.Fields[0].ValidateExamples() != nil || g.Profile.Fields[0].ValidateDomain() != nil {
		return out, collectionapi.ErrNotReady
	}
	return collectionapi.ExampleResult{Generation: g.Revision, Source: id.Snapshot, FieldID: field,
		Examples: g.Profile.Fields[0].Examples, Domain: g.Profile.Fields[0].Domain}, nil
}
func (a *CollectionAPI) Execute(ctx context.Context, c jsonprofile.Collection, in collectionapi.Query) (out collectionapi.Result, resultErr error) {
	if !collectionapi.ValidQueryBindings(c, in) {
		return out, collectionapi.ErrInvalid
	}
	if !in.Plan.WithinGraphBudget() {
		return out, collectionapi.ErrBudget
	}
	if in.Plan.Version == queryspec.JoinTreeV1 {
		return a.executeJoinTree(ctx, c, in)
	}
	if in.Plan.Relation != "" {
		return a.executeRelation(ctx, c, in)
	}
	if in.RightGeneration != 0 || in.RelationshipRevision != 0 || len(in.RightAfter) > 0 {
		return out, collectionapi.ErrInvalid
	}
	if in.Generation < 1 || in.Plan.Collection != c.CollectionID || in.Plan.Relation != "" {
		return out, collectionapi.ErrInvalid
	}
	if err := a.known(ctx, c); err != nil {
		return out, err
	}
	refs := singleReadAfter(c, in.After)
	cut, err := a.captureExecution(ctx, c.TenantID, []string{c.CollectionID}, refs, false)
	if err != nil {
		return out, apiError(err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.Result{}
		}
	}()
	ids, err := in.Plan.ReferencedFields()
	if err != nil {
		return out, collectionapi.ErrUnsupported
	}
	g, err := a.repo.Lookup(ctx, c, in.Generation, ids)
	if errors.Is(err, schemacatalog.ErrNotFound) {
		return out, collectionapi.ErrNotReady
	}
	if err != nil {
		return out, apiError(err)
	}
	if g.Revision != in.Generation {
		return out, collectionapi.ErrConflict
	}
	catalog, err := inferredQueryCatalog(cut, g, in.Plan)
	if err != nil {
		return out, apiError(err)
	}
	result, err := a.queryExecutor().Execute(ctx, cut, catalog, in.Plan, QueryLimits(in.Limits))
	if err != nil {
		return out, apiError(err)
	}
	source, _ := cut.SchemaIdentity(c.CollectionID)
	out = collectionapi.Result{Generation: g.Revision, Source: source.Snapshot, Complete: result.Complete, Count: result.Count, Sum: result.Sum}
	for _, row := range result.Records {
		out.Records = append(out.Records, collectionapi.QueryRecord{ID: row.ID, Raw: row.Raw})
	}
	if len(result.Groups) > 0 {
		out.Groups, err = json.Marshal(result.Groups)
	}
	return out, err
}
func (a *CollectionAPI) Get(ctx context.Context, k jsonprofile.RecordKey, op string) (out collectionapi.RawRecord, resultErr error) {
	if _, err := k.Encoding(); err != nil {
		return out, collectionapi.ErrInvalid
	}
	var after []collectionapi.After
	if op != "" {
		after = []collectionapi.After{{RecordID: k.RecordID, OperationID: op}}
	}
	cut, err := a.captureCollection(ctx, k.Collection, after, true)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.RawRecord{}
		}
	}()
	return a.readRaw(ctx, cut, k)
}

// Exact record retrieval deliberately does not depend on inference readiness.
// The same protected cut/use lifecycle as queries covers its bucket I/O.
func (a *CollectionAPI) readRaw(ctx context.Context, cut QueryCut, k jsonprofile.RecordKey) (out collectionapi.RawRecord, resultErr error) {
	resultErr = a.useRawPoint(ctx, cut, k, func(_ context.Context, point rawPoint) error {
		if point.payload.valid() {
			return collectionapi.ErrBudget
		}
		out.Revision, out.Raw = point.revision, point.raw
		return nil
	})
	if resultErr != nil {
		return collectionapi.RawRecord{}, resultErr
	}
	return out, nil
}

// A synchronous consumer owns the cut use for the entire body transfer. The
// query-engine lease is returned as soon as the pinned point lookup finishes.
func (a *CollectionAPI) readRawBody(ctx context.Context, cut QueryCut, k jsonprofile.RecordKey, visit func(revision, size int64, body io.Reader) error) error {
	return a.useRawPoint(ctx, cut, k, func(ctx context.Context, point rawPoint) error {
		if !point.payload.valid() {
			return visit(point.revision, int64(len(point.raw)), bytes.NewReader(point.raw))
		}
		key := externalPayloadKey(cut.tables[k.CollectionID].TableUUID, k, point.revision, point.operation)
		return a.admission.store.withExternalBody(ctx, key, point.payload, func(body io.Reader) error {
			return visit(point.revision, point.payload.size, body)
		})
	})
}

func (a *CollectionAPI) useRawPoint(ctx context.Context, cut QueryCut, k jsonprofile.RecordKey, visit func(context.Context, rawPoint) error) (resultErr error) {
	r := a.reader
	if err := r.lifetime.enter(); err != nil {
		return err
	}
	defer r.lifetime.active.Done()
	ctx, cancel := context.WithDeadline(ctx, cut.until)
	defer cancel()
	use, err := r.beginCutExecution(ctx, cut)
	if err != nil {
		return apiError(err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, r.finishCutExecution(cut, use))
	}()
	minimum := cut.visibilityMinimum[k.CollectionID][k.RecordID]
	snapshot := cut.tables[k.CollectionID]
	if snapshot.SnapshotID == 0 {
		if minimum > 0 {
			return apiError(ErrQueryVisibility)
		}
		return collectionapi.ErrMissing
	}
	point, err := r.readRawPoint(ctx, snapshot, k, minimum)
	if err != nil {
		return apiError(err)
	}
	return visit(ctx, point)
}

type rawPoint struct {
	revision  int64
	operation string
	raw       []byte
	payload   externalPayload
}

func (r *QueryReader) readRawPoint(ctx context.Context, s TableSnapshot, k jsonprofile.RecordKey, minimum int64) (point rawPoint, resultErr error) {
	db, release, err := r.queryDB(ctx, k.TenantID)
	if err != nil {
		return rawPoint{}, err
	}
	defer func() { release(resultErr == nil || errors.Is(resultErr, collectionapi.ErrMissing)) }()
	external := r.admission.store.externalPayloads != nil
	rows, err := db.QueryContext(ctx, `SELECT revision,operation_id,raw_bytes,content_hash,`+externalPayloadLengthColumn(external)+`,deleted FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND record_id=? AND (NOT deleted OR ?) LIMIT 2`, s.MetadataLocation, s.SnapshotID, k.TenantID, k.CollectionID, k.RecordID, minimum > 0)
	if err != nil {
		return rawPoint{}, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return rawPoint{}, err
		}
		if minimum > 0 {
			return rawPoint{}, ErrQueryVisibility
		}
		return rawPoint{}, collectionapi.ErrMissing
	}
	var digest string
	var length sql.NullInt64
	var deleted bool
	if err = rows.Scan(&point.revision, &point.operation, &point.raw, &digest, &length, &deleted); err != nil {
		return rawPoint{}, err
	}
	duplicate := rows.Next()
	if err = rows.Err(); err != nil {
		return rawPoint{}, err
	}
	if minimum > 0 && (duplicate || point.revision < minimum) {
		return rawPoint{}, ErrQueryVisibility
	}
	if deleted {
		return rawPoint{}, collectionapi.ErrMissing
	}
	if duplicate || point.revision < 1 || point.operation == "" {
		return rawPoint{}, ErrEvidence
	}
	if length.Valid {
		point.payload, err = externalPayloadReference(length.Int64, digest)
		if err != nil || point.raw != nil {
			return rawPoint{}, ErrEvidence
		}
	} else if hash := sha256.Sum256(point.raw); len(point.raw) == 0 || hex.EncodeToString(hash[:]) != digest {
		return rawPoint{}, ErrEvidence
	}
	return point, nil
}
func apiError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrQuerySchemaChanged) {
		return collectionapi.ErrSchemaChanged
	}
	if errors.Is(err, schemacatalog.ErrValidationCapacity) {
		return collectionapi.ErrCapacity
	}
	if errors.Is(err, schemacatalog.ErrField) {
		return collectionapi.ErrUnsupported
	}
	if errors.Is(err, schemacatalog.ErrSearch) {
		return collectionapi.ErrInvalid
	}
	for _, pair := range [][2]error{{ErrNotFound, collectionapi.ErrMissing}, {schemacatalog.ErrNotFound, collectionapi.ErrMissing}, {ErrConflict, collectionapi.ErrConflict}, {schemacatalog.ErrConflict, collectionapi.ErrConflict}, {schemacatalog.ErrNotReady, collectionapi.ErrNotReady}, {ErrQueryVisibility, collectionapi.ErrVisibility}, {ErrBackpressure, collectionapi.ErrCapacity}, {ErrExpired, collectionapi.ErrExpired}, {ErrInvalidOperation, collectionapi.ErrInvalid}, {ErrQueryPlan, collectionapi.ErrUnsupported}, {ErrQueryCoverage, collectionapi.ErrNotReady}, {ErrQueryBudget, collectionapi.ErrBudget}} {
		if errors.Is(err, pair[0]) {
			return pair[1]
		}
	}
	return err
}

var _ collectionapi.Records = (*CollectionAPI)(nil)
var _ collectionapi.Catalog = (*CollectionAPI)(nil)
var _ collectionapi.Executor = (*CollectionAPI)(nil)

func singleReadAfter(c jsonprofile.Collection, after []collectionapi.After) []ReadAfter {
	refs := make([]ReadAfter, 0, len(after))
	for _, ref := range after {
		refs = append(refs, ReadAfter{Key: jsonprofile.RecordKey{Collection: c, RecordID: ref.RecordID}, OperationID: ref.OperationID})
	}
	return refs
}
