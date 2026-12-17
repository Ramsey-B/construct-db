package collectionapi

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestQuestionPreparationDiagnostics(t *testing.T) {
	s := &Server{preparation: &preparationCounters{values: map[string]PreparationStat{}}}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.recordPreparation("fields", time.Now(), preparationFallback("search_product"), 0)
		}()
	}
	wg.Wait()
	s.recordPreparation("admission", time.Now(), preparationFallback("context_budget"), 40000)
	s.recordPreparation("whole", time.Now(), context.DeadlineExceeded, 0)
	s.recordPreparation("descriptions", time.Now(), errors.New("secret provider/tenant text"), 0)
	got := s.QuestionPreparationStats()
	if got["fields/search_product"].Count != 20 || got["admission/context_budget"].MaxContextBytes != 40000 || got["whole/deadline"].Count != 1 || got["descriptions/error"].Count != 1 || len(got) != 4 {
		t.Fatal(got)
	}
	delete(got, "fields/search_product")
	if s.QuestionPreparationStats()["fields/search_product"].Count != 20 {
		t.Fatal("snapshot aliases counters")
	}
	if !errors.Is(preparationFallback("search_product"), errQuestionWideSchema) {
		t.Fatal("diagnostic changed fallback semantics")
	}
	if (&Server{}).QuestionPreparationStats() != nil {
		t.Fatal("uninitialized diagnostics")
	}
}
