package metanav

import (
	"context"
	"time"
)

type ProviderInput struct {
	ID   string
	Text string
}

type ProviderVector struct {
	ID     string
	Values []float32
}

type ProviderUsage struct {
	PromptTokens int `json:"prompt_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

type ProviderResult struct {
	Vectors []ProviderVector
	Usage   ProviderUsage
}

type EmbeddingProvider interface {
	Model() string
	Embed(context.Context, []ProviderInput) (ProviderResult, error)
}

type DocumentPager interface {
	SemanticDocuments(context.Context, string, DocumentCursor, int) (DocumentPage, error)
}

// DocumentSnapshot is a stable metadata view used for a complete paged refresh.
// Close releases the backing read snapshot after every page has been consumed.
type DocumentSnapshot interface {
	DocumentPager
	Close() error
}

// SnapshotDocumentSource prevents a long refresh from mixing catalog generations
// when schemas or descriptions change between pages. Sources without this optional
// port retain eventual refresh behavior, but production catalog repositories use it.
type SnapshotDocumentSource interface {
	BeginSemanticSnapshot(context.Context, string) (DocumentSnapshot, error)
}

type ClaimedJob struct {
	EmbeddingJob
	Lease string
}

type WorkStore interface {
	Init(context.Context) error
	Refresh(context.Context, string, string, []Document) error
	Claim(context.Context, string, string, int, time.Duration) ([]ClaimedJob, error)
	Complete(context.Context, string, string, []ClaimedJob, ProviderResult) error
	Retry(context.Context, string, string, []ClaimedJob, time.Time) error
}

// StreamingWorkStore stages a complete metadata inventory in bounded pages and
// publishes it atomically. Until CommitRefresh succeeds, searches continue to
// use the previously committed inventory. The opaque refresh ID fences crashed
// or competing workers from publishing a partial or superseded scan.
type StreamingWorkStore interface {
	BeginRefresh(context.Context, string, string) (string, error)
	RefreshPage(context.Context, string, string, string, []Document) error
	CommitRefresh(context.Context, string, string, string) error
	AbortRefresh(context.Context, string, string, string) error
}

type WorkBudget struct {
	DailyRequests           int64
	DailyPromptTokens       int64
	GlobalDailyRequests     int64
	GlobalDailyPromptTokens int64
}

// BudgetStore reserves conservative request/token capacity before an external
// provider call. Reservations make concurrent workers share one durable budget.
type BudgetStore interface {
	Reserve(context.Context, string, string, WorkBudget, int64, time.Duration) (string, bool, error)
	Release(context.Context, string, string, string) error
}
