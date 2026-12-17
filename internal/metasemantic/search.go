package metasemantic

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"jsonstorage/internal/metanav"
)

func (s *Store) search(ctx context.Context, tenant, model string, query []float32, limit int) ([]metanav.Hit, metanav.SemanticCoverage, error) {
	if tenant == "" || model == "" || limit < 1 || limit > 100 {
		return nil, metanav.SemanticUnavailable, errors.New("invalid semantic search")
	}
	literal, err := vectorLiteral(query)
	if err != nil {
		return nil, metanav.SemanticUnavailable, err
	}
	coverage, covered, err := s.coverage(ctx, tenant, model)
	if err != nil {
		return nil, metanav.SemanticUnavailable, err
	}
	if covered == 0 {
		return nil, coverage, nil
	}
	// Repeated provider-shaped schemas must not consume the entire candidate
	// window. Structural summaries carry a value-free shape key; retain the best
	// match per identical shape before applying the caller's limit. Descriptions
	// and other document kinds remain independently ranked.
	rows, err := s.db.QueryContext(ctx, `WITH ranked AS (
 SELECT d.document,d.document_id,v.embedding <=> $4::vector distance,
 row_number() OVER (PARTITION BY
   CASE WHEN d.document->>'kind'='structural' AND COALESCE(d.document->>'diversity_key','')<>''
    THEN d.document->>'diversity_key' ELSE d.document_id END
  ORDER BY v.embedding <=> $4::vector,d.document_id) diversity_rank
 FROM json_schema.semantic_documents d
 JOIN json_schema.embedding_vectors v ON v.namespace=d.namespace AND v.tenant=d.tenant
  AND v.model=$3 AND v.digest=d.digest
 WHERE d.namespace=$1 AND d.tenant=$2 AND vector_dims(v.embedding)=vector_dims($4::vector)
)
SELECT document,1-distance score FROM ranked WHERE diversity_rank=1
ORDER BY distance,document_id LIMIT $5`,
		s.namespace, tenant, model, literal, limit)
	if err != nil {
		return nil, coverage, err
	}
	defer rows.Close()
	var out []metanav.Hit
	for rows.Next() {
		var document metanav.Document
		var raw []byte
		var score float64
		if err = rows.Scan(&raw, &score); err != nil || json.Unmarshal(raw, &document) != nil ||
			!document.Semantic || document.Tenant != tenant {
			if err == nil {
				err = errors.New("invalid semantic document")
			}
			return nil, coverage, err
		}
		out = append(out, metanav.Hit{Document: document, Score: score, Sources: []metanav.Source{metanav.SemanticSource}})
	}
	return out, coverage, rows.Err()
}

func (s *Store) coverage(ctx context.Context, tenant, model string) (metanav.SemanticCoverage, int, error) {
	var total, covered, stale int
	err := s.db.QueryRowContext(ctx, `SELECT count(*),count(v.digest)
FROM json_schema.semantic_documents d
LEFT JOIN json_schema.embedding_vectors v ON v.namespace=d.namespace AND v.tenant=d.tenant
 AND v.model=$3 AND v.digest=d.digest
WHERE d.namespace=$1 AND d.tenant=$2`, s.namespace, tenant, model).Scan(&total, &covered)
	if err != nil {
		return metanav.SemanticUnavailable, 0, err
	}
	err = s.db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.embedding_vectors v
WHERE v.namespace=$1 AND v.tenant=$2 AND v.model=$3
 AND NOT EXISTS (SELECT 1 FROM json_schema.semantic_documents d
  WHERE d.namespace=v.namespace AND d.tenant=v.tenant AND d.digest=v.digest)`,
		s.namespace, tenant, model).Scan(&stale)
	if err != nil {
		return metanav.SemanticUnavailable, 0, err
	}
	coverage := metanav.SemanticUnavailable
	if total > 0 && covered == total {
		coverage = metanav.SemanticReady
	} else if covered > 0 {
		coverage = metanav.SemanticPartial
	} else if total > 0 && stale > 0 {
		coverage = metanav.SemanticStale
	}
	var budgetExhausted bool
	err = s.db.QueryRowContext(ctx, `SELECT COALESCE((SELECT exhausted
FROM json_schema.embedding_budget_state
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND day=current_date),false)`,
		s.namespace, tenant, model).Scan(&budgetExhausted)
	if err != nil {
		return metanav.SemanticUnavailable, 0, err
	}
	if budgetExhausted {
		coverage = metanav.SemanticBudget
	}
	return coverage, covered, nil
}

type Searcher struct {
	store    *Store
	provider metanav.EmbeddingProvider
	budget   metanav.WorkBudget
}

func NewSearcher(store *Store, provider metanav.EmbeddingProvider) (*Searcher, error) {
	if store == nil || provider == nil || provider.Model() == "" {
		return nil, errors.New("semantic search configuration")
	}
	return &Searcher{store: store, provider: provider}, nil
}

func NewBudgetedSearcher(store *Store, provider metanav.EmbeddingProvider, budget metanav.WorkBudget) (*Searcher, error) {
	searcher, err := NewSearcher(store, provider)
	if err != nil || budget.DailyRequests < 1 || budget.DailyPromptTokens < 1 {
		if err == nil {
			err = errors.New("semantic search budget configuration")
		}
		return nil, err
	}
	searcher.budget = budget
	return searcher, nil
}

func (s *Searcher) SearchMetadata(ctx context.Context, tenant, query string, limit int) ([]metanav.Hit, metanav.SemanticCoverage, error) {
	if tenant == "" || strings.TrimSpace(query) == "" || limit < 1 || limit > 100 {
		return nil, metanav.SemanticUnavailable, errors.New("invalid semantic search")
	}
	coverage, covered, err := s.store.coverage(ctx, tenant, s.provider.Model())
	if err != nil || covered == 0 {
		return nil, coverage, err
	}
	reservation := ""
	if s.budget.DailyRequests > 0 {
		var ok bool
		reservation, ok, err = s.store.Reserve(ctx, tenant, s.provider.Model(), s.budget, int64(len(query)), 2*time.Minute)
		if err != nil {
			return nil, metanav.SemanticUnavailable, err
		}
		if !ok {
			return nil, metanav.SemanticBudget, nil
		}
		defer s.store.Release(context.WithoutCancel(ctx), tenant, s.provider.Model(), reservation)
	}
	result, err := s.provider.Embed(ctx, []metanav.ProviderInput{{ID: "query", Text: query}})
	if err != nil || len(result.Vectors) != 1 || result.Vectors[0].ID != "query" {
		if err == nil {
			err = errors.New("invalid semantic query embedding")
		}
		return nil, metanav.SemanticUnavailable, err
	}
	if reservation != "" {
		if err = s.store.RecordUsage(ctx, tenant, s.provider.Model(), result.Usage.PromptTokens); err != nil {
			return nil, metanav.SemanticUnavailable, err
		}
	}
	return s.store.search(ctx, tenant, s.provider.Model(), result.Vectors[0].Values, limit)
}

var _ metanav.SemanticSearcher = (*Searcher)(nil)
