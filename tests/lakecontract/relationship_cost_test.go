package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Finite diagnostic over retained mixed-gate candidates. No publication, queue
// reordering, approval, policy changes or model calls. Validation may cache exact
// evidence. The two passes separate first measurement from identical-source reuse.
func TestLakeRetainedRelationshipCost(t *testing.T) {
	warehouse := os.Getenv("LAKE_RELATIONSHIP_COST_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained warehouse in isolated Compose only")
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, noWorkers: true}
	h.open()
	defer h.close()
	rows, err := db.Query(`SELECT a.payload FROM json_schema.automatic_relationships a
JOIN json_schema.background_jobs j ON j.namespace=a.namespace AND j.tenant=a.tenant AND j.target=a.id
WHERE a.namespace=$1 AND a.state='candidate' AND j.kind='relationship_validate' AND j.state='pending'
ORDER BY j.priority DESC,j.job_id LIMIT 24`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	var candidates []schemacatalog.AutomaticRelationshipRecord
	for rows.Next() {
		var raw []byte
		var r schemacatalog.AutomaticRelationshipRecord
		if err = rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(raw, &r); err != nil {
			t.Fatal(err)
		}
		candidates = append(candidates, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(candidates) != 24 {
		t.Fatal("requires 24 retained pending pairs", len(candidates), err)
	}
	previous := map[string]schemacatalog.ExactRelationshipEvidence{}
	for pass := 0; pass < 4; pass++ {
		measured := &timedValidationRepository{Repository: h.repo, totals: map[string]time.Duration{}, counts: map[string]int{}}
		ports, err := lakerecords.NewCollectionAPI(h.a, h.r, measured)
		if err != nil {
			t.Fatal(err)
		}
		if pass >= 2 {
			// Hide only the optional cache port for both comparison arms. In
			// pass 2 also omit private domains, forcing the unchanged SQL path.
			ports, err = lakerecords.NewCollectionAPI(h.a, h.r, domainCostCatalog{Catalog: h.repo, strip: pass == 2})
			if err != nil {
				t.Fatal(err)
			}
		}
		totals := map[string]time.Duration{}
		counts := map[string]int{}
		cache := map[string]int{}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		ctx = lakerecords.WithQueryPhaseObserver(ctx, func(e lakerecords.QueryPhaseEvent) {
			if e.End {
				totals[e.Phase] += e.Elapsed
				counts[e.Phase]++
			}
		})
		for _, r := range candidates {
			d := r.Evidence.Definition
			v, e := ports.ValidateRelationship(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: d.Left.Collection}, collectionapi.RelationshipValidationRequest{Definition: d})
			if e != nil {
				cancel()
				t.Fatal(e)
			}
			if !v.Complete || !v.Evidence.Valid() {
				t.Fatal("incomplete validation")
			}
			cache[v.Cache]++
			if pass == 0 {
				previous[r.ID] = v.Evidence
			} else if !reflect.DeepEqual(previous[r.ID], v.Evidence) {
				t.Fatal("cache changed exact evidence")
			}
		}
		cancel()
		phases := []string{}
		for phase := range totals {
			phases = append(phases, phase)
		}
		sort.Strings(phases)
		t.Logf("warehouse=%s pass=%d pairs=%d cache=%v", warehouse, pass, len(candidates), cache)
		for _, phase := range phases {
			t.Logf("phase=%s calls=%d total_ms=%.3f", phase, counts[phase], float64(totals[phase])/float64(time.Millisecond))
		}
		for _, phase := range []string{"lookup", "cache_load", "cache_save"} {
			t.Logf("repository_phase=%s calls=%d total_ms=%.3f", phase, measured.counts[phase], float64(measured.totals[phase])/float64(time.Millisecond))
		}
	}
}

type timedValidationRepository struct {
	*schemapg.Repository
	totals map[string]time.Duration
	counts map[string]int
}

func (r *timedValidationRepository) measure(phase string) func() {
	start := time.Now()
	return func() { r.counts[phase]++; r.totals[phase] += time.Since(start) }
}
func (r *timedValidationRepository) Lookup(ctx context.Context, c jsonprofile.Collection, revision int64, ids []string) (schemacatalog.Generation, error) {
	defer r.measure("lookup")()
	return r.Repository.Lookup(ctx, c, revision, ids)
}
func (r *timedValidationRepository) LoadValidation(ctx context.Context, id schemacatalog.ValidationIdentity) (schemacatalog.ExactRelationshipEvidence, bool, error) {
	defer r.measure("cache_load")()
	return r.Repository.LoadValidation(ctx, id)
}
func (r *timedValidationRepository) SaveValidation(ctx context.Context, id schemacatalog.ValidationIdentity, evidence schemacatalog.ExactRelationshipEvidence) error {
	defer r.measure("cache_save")()
	return r.Repository.SaveValidation(ctx, id, evidence)
}

func TestLakeRetainedNominationStepCost(t *testing.T) {
	warehouse := os.Getenv("LAKE_RELATIONSHIP_COST_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained fixture only")
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, noWorkers: true}
	h.open()
	defer h.close()
	r := &timedNominationRepository{Repository: h.repo, totals: map[string]time.Duration{}, counts: map[string]int{}}
	ports, err := lakerecords.NewCollectionAPI(h.a, h.r, r)
	if err != nil {
		t.Fatal(err)
	}
	// Use the identical policy artifact so replay only coalesces existing work.
	policyRaw, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if err = json.Unmarshal(policyRaw, &policy); err != nil {
		t.Fatal(err)
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	ports, err = ports.WithInferredRelationships(&policy)
	if err != nil {
		t.Fatal(err)
	}
	handlers, err := lakerecords.AutomaticRelationshipHandlers(ports, r)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT spec FROM json_schema.background_jobs WHERE namespace=$1 AND kind='relationship_candidates' AND state='completed' ORDER BY job_id LIMIT 24`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	var specs []backgroundwork.JobSpec
	for rows.Next() {
		var raw []byte
		var spec backgroundwork.JobSpec
		if err = rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(raw, &spec); err != nil {
			t.Fatal(err)
		}
		specs = append(specs, spec)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(specs) != 24 {
		t.Fatal(len(specs), err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := time.Now()
	for _, spec := range specs {
		if _, _, err = handlers[0].Step(ctx, backgroundwork.Claim{Spec: spec}, spec.Required); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("replayed_seed_steps=%d elapsed_ms=%d", len(specs), time.Since(start).Milliseconds())
	for _, phase := range []string{"search", "candidate", "candidate_decided", "enqueue", "enqueue_batch"} {
		t.Logf("phase=%s calls=%d total_ms=%.3f", phase, r.counts[phase], float64(r.totals[phase])/float64(time.Millisecond))
	}
}

type timedNominationRepository struct {
	*schemapg.Repository
	totals map[string]time.Duration
	counts map[string]int
}

func (r *timedNominationRepository) measure(phase string) func() {
	start := time.Now()
	return func() { r.counts[phase]++; r.totals[phase] += time.Since(start) }
}
func (r *timedNominationRepository) Relationships(ctx context.Context, c jsonprofile.Collection, f string, s schemacatalog.RelationshipSearch) (schemacatalog.RelationshipPage, error) {
	defer r.measure("search")()
	return r.Repository.Relationships(ctx, c, f, s)
}
func (r *timedNominationRepository) UpsertAutomaticCandidate(ctx context.Context, t string, c schemacatalog.AutomaticRelationshipRecord) (schemacatalog.AutomaticRelationshipRecord, bool, error) {
	defer r.measure("candidate")()
	out, changed, err := r.Repository.UpsertAutomaticCandidate(ctx, t, c)
	if err == nil && out.State != "candidate" {
		r.counts["candidate_decided"]++
	}
	return out, changed, err
}

func (r *timedNominationRepository) EnqueueBatch(ctx context.Context, requests []backgroundwork.EnqueueRequest) ([]backgroundwork.EnqueueResult, error) {
	defer r.measure("enqueue_batch")()
	return r.Repository.EnqueueBatch(ctx, requests)
}
func (r *timedNominationRepository) Enqueue(ctx context.Context, s backgroundwork.JobSpec, p int, n time.Time) (backgroundwork.EnqueueResult, error) {
	defer r.measure("enqueue")()
	return r.Repository.Enqueue(ctx, s, p, n)
}

// Identical retained metadata requests before/after hydration changes. The digest
// covers the full ordered responses, including truncation and scoring evidence.
func TestLakeRetainedNominationCost(t *testing.T) {
	warehouse := os.Getenv("LAKE_RELATIONSHIP_COST_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained fixture only")
	}
	db := queueControl(t)
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT c.collection,c.revision,d.field_id FROM json_schema.current c JOIN json_schema.discovery_fields d USING(catalog_id)
WHERE c.namespace=$1 AND c.tenant='acceptance-primary' AND d.signature->>'kind'='string'
ORDER BY c.collection,d.field_id LIMIT 128`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	type request struct {
		collection, field string
		revision          int64
	}
	var requests []request
	for rows.Next() {
		var r request
		if err = rows.Scan(&r.collection, &r.revision, &r.field); err != nil {
			t.Fatal(err)
		}
		requests = append(requests, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(requests) != 128 {
		t.Fatal(len(requests), err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := time.Now()
	digest := sha256.New()
	candidates := 0
	for _, r := range requests {
		page, e := repo.Relationships(ctx, jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: r.collection}, r.field, schemacatalog.RelationshipSearch{Generation: r.revision, Limit: 4})
		if e != nil {
			t.Fatal(e)
		}
		raw, _ := json.Marshal(page)
		digest.Write(raw)
		candidates += len(page.Candidates)
	}
	t.Logf("warehouse=%s requests=%d candidates=%d elapsed_ms=%d digest=%x", warehouse, len(requests), candidates, time.Since(start).Milliseconds(), digest.Sum(nil))
}

type domainCostCatalog struct {
	schemacatalog.Catalog
	strip bool
}

func (c domainCostCatalog) Lookup(ctx context.Context, col jsonprofile.Collection, revision int64, ids []string) (schemacatalog.Generation, error) {
	g, err := c.Catalog.Lookup(ctx, col, revision, ids)
	if c.strip {
		g.Profile.Fields = append([]jsonprofile.Field(nil), g.Profile.Fields...)
		for i := range g.Profile.Fields {
			g.Profile.Fields[i].Domain = nil
		}
	}
	return g, err
}
