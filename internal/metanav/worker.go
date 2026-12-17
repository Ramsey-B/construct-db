package metanav

import (
	"context"
	"errors"
	"time"
)

type EmbeddingPolicyReader interface {
	EmbeddingAutomationEnabled(context.Context, string) (bool, error)
}

type Worker struct {
	Tenant       string
	Source       DocumentPager
	Store        WorkStore
	Provider     EmbeddingProvider
	Poll         time.Duration
	Lease        time.Duration
	MaxDocuments int
	MaxTextBytes int
	Budget       WorkBudget
}

func (w Worker) validate() error {
	if w.Tenant == "" || w.Source == nil || w.Store == nil || w.Provider == nil ||
		w.Provider.Model() == "" || w.Poll < 10*time.Millisecond || w.Poll > time.Minute ||
		w.Lease < time.Second || w.Lease > 10*time.Minute ||
		w.MaxDocuments < 1 || w.MaxDocuments > 64 ||
		w.MaxTextBytes < 1 || w.MaxTextBytes > 256<<10 ||
		w.Budget.DailyRequests < 0 || w.Budget.DailyPromptTokens < 0 ||
		w.Budget.GlobalDailyRequests < 0 || w.Budget.GlobalDailyPromptTokens < 0 ||
		((w.Budget.DailyRequests == 0) != (w.Budget.DailyPromptTokens == 0)) ||
		((w.Budget.GlobalDailyRequests == 0) != (w.Budget.GlobalDailyPromptTokens == 0)) {
		return errors.New("invalid semantic worker")
	}
	if w.Budget.DailyRequests > 0 {
		if _, ok := w.Store.(BudgetStore); !ok {
			return errors.New("semantic store does not support budgets")
		}
	}
	return nil
}

func (w Worker) RunOnce(ctx context.Context) error {
	if err := w.validate(); err != nil {
		return err
	}
	if policies, ok := w.Source.(EmbeddingPolicyReader); ok {
		enabled, err := policies.EmbeddingAutomationEnabled(ctx, w.Tenant)
		if err != nil {
			return err
		}
		if !enabled {
			return w.clearInventory(ctx)
		}
	}
	if err := w.refreshInventory(ctx); err != nil {
		return err
	}
	for {
		worked, err := w.embedOnce(ctx)
		if err != nil || !worked {
			return err
		}
	}
}

func (w Worker) clearInventory(ctx context.Context) error {
	stream, ok := w.Store.(StreamingWorkStore)
	if !ok {
		return w.Store.Refresh(ctx, w.Tenant, w.Provider.Model(), nil)
	}
	refresh, err := stream.BeginRefresh(ctx, w.Tenant, w.Provider.Model())
	if err != nil {
		return err
	}
	if err = stream.CommitRefresh(ctx, w.Tenant, w.Provider.Model(), refresh); err != nil {
		_ = stream.AbortRefresh(context.WithoutCancel(ctx), w.Tenant, w.Provider.Model(), refresh)
		return err
	}
	return nil
}

func (w Worker) refreshInventory(ctx context.Context) error {
	if stream, ok := w.Store.(StreamingWorkStore); ok {
		return w.streamInventory(ctx, stream)
	}
	var documents []Document
	cursor := DocumentCursor{}
	for pages := 0; ; pages++ {
		if pages == 1000 {
			return errors.New("semantic document inventory exceeds bounded scan")
		}
		page, err := w.Source.SemanticDocuments(ctx, w.Tenant, cursor, 100)
		if err != nil {
			return err
		}
		documents = append(documents, page.Documents...)
		if page.Next.Empty() {
			break
		}
		cursor = page.Next
	}
	return w.Store.Refresh(ctx, w.Tenant, w.Provider.Model(), documents)
}

func (w Worker) streamInventory(ctx context.Context, store StreamingWorkStore) (err error) {
	refresh, err := store.BeginRefresh(ctx, w.Tenant, w.Provider.Model())
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = store.AbortRefresh(context.WithoutCancel(ctx), w.Tenant, w.Provider.Model(), refresh)
		}
	}()
	source := w.Source
	var snapshot DocumentSnapshot
	if snapshots, ok := w.Source.(SnapshotDocumentSource); ok {
		snapshot, err = snapshots.BeginSemanticSnapshot(ctx, w.Tenant)
		if err != nil {
			return err
		}
		source = snapshot
		defer func() {
			if snapshot != nil {
				_ = snapshot.Close()
			}
		}()
	}
	cursor := DocumentCursor{}
	for {
		page, pageErr := source.SemanticDocuments(ctx, w.Tenant, cursor, 100)
		if pageErr != nil {
			return pageErr
		}
		if len(page.Documents) > 100 {
			return errors.New("semantic document source exceeded page bound")
		}
		if len(page.Documents) > 0 {
			if err = store.RefreshPage(ctx, w.Tenant, w.Provider.Model(), refresh, page.Documents); err != nil {
				return err
			}
		}
		if page.Next.Empty() {
			break
		}
		if page.Next == cursor {
			return errors.New("semantic document cursor did not advance")
		}
		cursor = page.Next
	}
	if snapshot != nil {
		if err = snapshot.Close(); err != nil {
			return err
		}
		snapshot = nil
	}
	if err = store.CommitRefresh(ctx, w.Tenant, w.Provider.Model(), refresh); err != nil {
		return err
	}
	committed = true
	return nil
}

func (w Worker) embedOnce(ctx context.Context) (bool, error) {
	claimed, err := w.Store.Claim(ctx, w.Tenant, w.Provider.Model(), w.MaxDocuments, w.Lease)
	if err != nil || len(claimed) == 0 {
		return false, err
	}
	jobs := make([]EmbeddingJob, len(claimed))
	for i := range claimed {
		jobs[i] = claimed[i].EmbeddingJob
	}
	batch, err := BatchEmbeddingWork(jobs, w.MaxDocuments, w.MaxTextBytes)
	if err != nil {
		_ = w.Store.Retry(ctx, w.Tenant, w.Provider.Model(), claimed, time.Now().Add(w.Poll))
		return true, err
	}
	selectedDigests := make(map[string]bool, len(batch.Jobs))
	for _, job := range batch.Jobs {
		selectedDigests[job.Digest] = true
	}
	var selected, deferred []ClaimedJob
	for _, job := range claimed {
		if selectedDigests[job.Digest] {
			selected = append(selected, job)
		} else {
			deferred = append(deferred, job)
		}
	}
	if len(deferred) > 0 {
		if err := w.Store.Retry(ctx, w.Tenant, w.Provider.Model(), deferred, time.Now()); err != nil {
			return true, err
		}
	}
	inputs := make([]ProviderInput, len(selected))
	var reservedTokens int64
	for i := range selected {
		inputs[i] = ProviderInput{ID: selected[i].Digest, Text: selected[i].Text}
		reservedTokens += int64(len(selected[i].Text))
	}
	reservation := ""
	if w.Budget.DailyRequests > 0 {
		var ok bool
		reservation, ok, err = w.Store.(BudgetStore).Reserve(ctx, w.Tenant, w.Provider.Model(), w.Budget, reservedTokens, w.Lease)
		if err != nil {
			_ = w.Store.Retry(ctx, w.Tenant, w.Provider.Model(), selected, time.Now().Add(w.Poll))
			return true, err
		}
		if !ok {
			tomorrow := time.Now().UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
			return true, w.Store.Retry(ctx, w.Tenant, w.Provider.Model(), selected, tomorrow)
		}
	}
	result, err := w.Provider.Embed(ctx, inputs)
	if err != nil {
		if reservation != "" {
			_ = w.Store.(BudgetStore).Release(ctx, w.Tenant, w.Provider.Model(), reservation)
		}
		_ = w.Store.Retry(ctx, w.Tenant, w.Provider.Model(), selected, time.Now().Add(w.Poll))
		return true, err
	}
	if err = w.Store.Complete(ctx, w.Tenant, w.Provider.Model(), selected, result); err != nil {
		if reservation != "" {
			_ = w.Store.(BudgetStore).Release(ctx, w.Tenant, w.Provider.Model(), reservation)
		}
		return true, err
	}
	if reservation != "" {
		return true, w.Store.(BudgetStore).Release(ctx, w.Tenant, w.Provider.Model(), reservation)
	}
	return true, nil
}

func (w Worker) Run(ctx context.Context) error {
	if err := w.validate(); err != nil {
		return err
	}
	if err := w.Store.Init(ctx); err != nil {
		return err
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if err := w.RunOnce(ctx); err != nil && ctx.Err() == nil {
				timer.Reset(w.Poll)
				continue
			}
			timer.Reset(w.Poll)
		}
	}
}
