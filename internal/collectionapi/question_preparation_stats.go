package collectionapi

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"
)

// PreparationStat contains aggregate diagnostics only: no tenant, question,
// collection, path, values or provider error text. Stage/reason keys are fixed
// application-owned labels; counters are process-local and cumulative.
type PreparationStat struct {
	Count, Nanoseconds uint64
	MaxContextBytes    int
}

type preparationCounters struct {
	mu     sync.Mutex
	values map[string]PreparationStat
}

func (s *Server) QuestionPreparationStats() map[string]PreparationStat {
	if s.preparation == nil {
		return nil
	}
	s.preparation.mu.Lock()
	defer s.preparation.mu.Unlock()
	return maps.Clone(s.preparation.values)
}

type preparationFailure struct {
	reason string
	cause  error
}

func (e *preparationFailure) Error() string { return e.reason }
func (e *preparationFailure) Unwrap() error { return e.cause }
func preparationFallback(reason string) error {
	return &preparationFailure{reason: reason, cause: errQuestionWideSchema}
}

func (s *Server) recordPreparation(stage string, start time.Time, err error, contextBytes int) {
	if s.preparation == nil {
		return
	}
	reason := "prepared"
	var detail *preparationFailure
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		reason = "deadline"
	case errors.Is(err, context.Canceled):
		reason = "canceled"
	case errors.As(err, &detail):
		reason = detail.reason
	case errors.Is(err, errQuestionPublicationRace):
		reason = "publication_race"
	case errors.Is(err, errQuestionMetadataBudget), errors.Is(err, ErrBudget):
		reason = "metadata_budget"
	case errors.Is(err, errQuestionWideSchema):
		reason = "wide_schema"
	case errors.Is(err, ErrConflict), errors.Is(err, errQuestionSchemaChanged):
		reason = "incompatible_evidence"
	case err != nil:
		reason = "error"
	}
	s.preparation.mu.Lock()
	defer s.preparation.mu.Unlock()
	key := stage + "/" + reason
	v := s.preparation.values[key]
	v.Count++
	v.Nanoseconds += uint64(time.Since(start))
	v.MaxContextBytes = max(v.MaxContextBytes, contextBytes)
	s.preparation.values[key] = v
}
