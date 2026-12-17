package lakerecords

import (
	"context"
	"reflect"
	"sort"
	"sync"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type relationshipBatchKey struct{}
type relationshipClaimKey struct{}

// This scope belongs to already-leased jobs, not elapsed-time cache entries.
// It contains source identities only. SQL cannot consume it as an executable cut.
type relationshipObservationBatch struct {
	ctx                 context.Context
	mu                  sync.Mutex
	claims              []backgroundwork.Claim
	api                 *CollectionAPI
	store               schemacatalog.AutomaticRelationshipStore
	initialized, closed bool
	err                 error
	sources             map[string]jsonprofile.Source
	sourceErrors        map[string]error
	definitions         map[string]schemacatalog.RelationDefinition
	chargedJob          string
	reads               int64
}

func (h relationshipValidationHandler) WithClaimBatch(ctx context.Context, claims []backgroundwork.Claim) (context.Context, func()) {
	b := &relationshipObservationBatch{ctx: ctx, api: h.api, store: h.store, claims: append([]backgroundwork.Claim(nil), claims...)}
	return context.WithValue(ctx, relationshipBatchKey{}, b), func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.closed = true
		b.sources, b.definitions, b.claims = nil, nil, nil
		b.sourceErrors = nil
	}
}

func (b *relationshipObservationBatch) observe(ctx context.Context, job, tenant string, d schemacatalog.RelationDefinition) ([2]jsonprofile.Source, error) {
	var empty [2]jsonprofile.Source
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || len(b.claims) < 2 || len(b.claims) > backgroundwork.MaxClaimBatch {
		return empty, ErrQueryCut
	}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if err := b.ctx.Err(); err != nil {
		return empty, err
	}
	allowed := false
	for _, c := range b.claims {
		if c.Spec.Tenant != tenant {
			return empty, ErrQueryCut
		}
		if c.JobID == job {
			allowed = true
		}
	}
	if !allowed {
		return empty, ErrQueryCut
	}
	if err := b.api.reader.lifetime.enter(); err != nil {
		return empty, err
	}
	defer b.api.reader.lifetime.active.Done()
	if !b.initialized {
		b.initialized, b.chargedJob = true, job
		b.err = b.initialize(ctx, tenant)
	}
	if b.err != nil {
		return empty, b.err
	}
	if !reflect.DeepEqual(b.definitions[job], d) {
		return empty, ErrQueryCut
	}
	for _, name := range []string{d.Left.Collection, d.Right.Collection} {
		if err := b.sourceErrors[name]; err != nil {
			return empty, err
		}
	}
	l, lok := b.sources[d.Left.Collection]
	r, rok := b.sources[d.Right.Collection]
	if !lok || !rok {
		return empty, ErrQueryCut
	}
	queryPhase(ctx, "relationship_observation_batch_member", -1)()
	return [2]jsonprofile.Source{l, r}, nil
}

func (b *relationshipObservationBatch) initialize(ctx context.Context, tenant string) error {
	defer queryPhase(ctx, "relationship_observation_batch", -1)()
	ids := make([]string, 0, len(b.claims))
	for _, c := range b.claims {
		ids = append(ids, c.Spec.Target)
	}
	b.reads++
	records, err := pendingAutomaticRelationships(ctx, b.store, tenant, ids)
	if err != nil {
		return err
	}
	b.definitions = map[string]schemacatalog.RelationDefinition{}
	names := map[string]bool{}
	for _, c := range b.claims {
		for _, record := range records {
			if record.ID != c.Spec.Target || record.InputRevision != claimInput(c, "candidate") || record.State != "candidate" {
				continue
			}
			d := record.Evidence.Definition
			if d.Validate(tenant) != nil || len(d.Pairs) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil {
				continue
			}
			b.definitions[c.JobID] = d
			names[d.Left.Collection], names[d.Right.Collection] = true, true
		}
	}
	collections := make([]string, 0, len(names))
	for name := range names {
		collections = append(collections, name)
	}
	sort.Strings(collections)
	b.reads += int64(len(collections))
	b.sources = map[string]jsonprofile.Source{}
	b.sourceErrors = map[string]error{}
	loaded := make([]jsonprofile.Source, len(collections))
	errs := make([]error, len(collections))
	var workers sync.WaitGroup
	for lane := 0; lane < min(2, len(collections)); lane++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := lane; i < len(collections); i += 2 {
				c := jsonprofile.Collection{TenantID: tenant, CollectionID: collections[i]}
				table, err := tableName(c)
				if err == nil {
					err = ctx.Err()
				}
				if err == nil {
					var snapshot TableSnapshot
					snapshot, err = b.api.reader.load(ctx, table)
					if err == nil && !validSnapshot(snapshot) {
						err = ErrQueryCut
					}
					if err == nil {
						err = b.api.reader.bindSchemaContent(ctx, c, &snapshot)
					}
					if err == nil {
						loaded[i] = schemaSnapshotIdentity(c, snapshot)
					}
				}
				errs[i] = err
			}
		}()
	}
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, name := range collections {
		queryPhase(ctx, "relationship_observation_source", -1)()
		b.sources[name], b.sourceErrors[name] = loaded[i], errs[i]
	}
	return nil
}

func relationshipBatchReads(ctx context.Context, job string) int64 {
	b, ok := ctx.Value(relationshipBatchKey{}).(*relationshipObservationBatch)
	if !ok {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.chargedJob == job {
		return b.reads
	}
	return 0
}

var _ backgroundwork.ClaimBatchHandler = relationshipValidationHandler{}
