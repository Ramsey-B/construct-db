package uihost

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type UsageTotals struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	Events           int64 `json:"events"`
	ProviderCalls    int64 `json:"provider_calls"`
}

type UsageDaily struct {
	Day    string `json:"day"`
	Source string `json:"source"`
	UsageTotals
}

type UsageDimension struct {
	Model  string `json:"model"`
	Effort string `json:"effort"`
	UsageTotals
}

type UsageSummary struct {
	Scope         string           `json:"scope"`
	Totals        UsageTotals      `json:"totals"`
	Daily         []UsageDaily     `json:"daily"`
	ByModelEffort []UsageDimension `json:"by_model_effort"`
}

type UsageReport struct {
	User   UsageSummary `json:"user"`
	Tenant UsageSummary `json:"tenant"`
}

type UsageStore struct{ db *sql.DB }

func NewUsageStore(db *sql.DB) *UsageStore { return &UsageStore{db: db} }

func recordUsageTx(ctx context.Context, tx *sql.Tx, identity Identity, threadID, source string, usage ChatUsage) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO ui.usage_events
(tenant_id,user_id,thread_id,source,model,effort,prompt_tokens,completion_tokens,auto_reason,provider_called)
VALUES($1,$2,NULLIF($3,''),$4,$5,$6,$7,$8,$9,$10)`, identity.TenantID, identity.UserID, threadID, source,
		usage.Model, usage.Effort, usage.PromptTokens, usage.CompletionTokens, usage.AutoReason, usage.ProviderCalled); err != nil {
		return err
	}
	providerCalls := int64(0)
	if usage.ProviderCalled {
		providerCalls = 1
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO ui.usage_daily
(tenant_id,user_id,day,source,tokens_in,tokens_out,event_count,provider_calls)
VALUES($1,$2,CURRENT_DATE,$3,$4,$5,1,$6)
ON CONFLICT (tenant_id,user_id,day,source) DO UPDATE SET
 tokens_in=ui.usage_daily.tokens_in+EXCLUDED.tokens_in,
 tokens_out=ui.usage_daily.tokens_out+EXCLUDED.tokens_out,
 event_count=ui.usage_daily.event_count+1,
 provider_calls=ui.usage_daily.provider_calls+EXCLUDED.provider_calls`, identity.TenantID, identity.UserID, source,
		usage.PromptTokens, usage.CompletionTokens, providerCalls)
	return err
}

func (s *UsageStore) Record(ctx context.Context, identity Identity, threadID, source string, usage ChatUsage) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = recordUsageTx(ctx, tx, identity, threadID, source, usage); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *UsageStore) Report(ctx context.Context, identity Identity) (UsageReport, error) {
	user, err := s.summary(ctx, identity, true)
	if err != nil {
		return UsageReport{}, err
	}
	tenant, err := s.summary(ctx, identity, false)
	if err != nil {
		return UsageReport{}, err
	}
	return UsageReport{User: user, Tenant: tenant}, nil
}

func (s *UsageStore) summary(ctx context.Context, identity Identity, userOnly bool) (UsageSummary, error) {
	summary := UsageSummary{Scope: "tenant", Daily: make([]UsageDaily, 0), ByModelEffort: make([]UsageDimension, 0)}
	filter, args := "tenant_id=$1", []any{identity.TenantID}
	if userOnly {
		summary.Scope, filter, args = "user", "tenant_id=$1 AND user_id=$2", []any{identity.TenantID, identity.UserID}
	}
	if err := s.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COALESCE(sum(tokens_in),0),COALESCE(sum(tokens_out),0),COALESCE(sum(event_count),0),COALESCE(sum(provider_calls),0) FROM ui.usage_daily WHERE %s`, filter), args...).
		Scan(&summary.Totals.PromptTokens, &summary.Totals.CompletionTokens, &summary.Totals.Events, &summary.Totals.ProviderCalls); err != nil {
		return UsageSummary{}, err
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT day,source,sum(tokens_in),sum(tokens_out),sum(event_count),sum(provider_calls)
FROM ui.usage_daily WHERE %s AND day >= CURRENT_DATE - 89 GROUP BY day,source ORDER BY day DESC,source`, filter), args...)
	if err != nil {
		return UsageSummary{}, err
	}
	for rows.Next() {
		var item UsageDaily
		var day time.Time
		if err = rows.Scan(&day, &item.Source, &item.PromptTokens, &item.CompletionTokens, &item.Events, &item.ProviderCalls); err != nil {
			rows.Close()
			return UsageSummary{}, err
		}
		item.Day = day.Format("2006-01-02")
		summary.Daily = append(summary.Daily, item)
	}
	if err = rows.Close(); err != nil {
		return UsageSummary{}, err
	}
	eventFilter := filter
	rows, err = s.db.QueryContext(ctx, fmt.Sprintf(`SELECT model,effort,sum(prompt_tokens),sum(completion_tokens),count(*),count(*) FILTER (WHERE provider_called)
FROM ui.usage_events WHERE %s GROUP BY model,effort ORDER BY sum(prompt_tokens+completion_tokens) DESC,model,effort`, eventFilter), args...)
	if err != nil {
		return UsageSummary{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var item UsageDimension
		if err = rows.Scan(&item.Model, &item.Effort, &item.PromptTokens, &item.CompletionTokens, &item.Events, &item.ProviderCalls); err != nil {
			return UsageSummary{}, err
		}
		summary.ByModelEffort = append(summary.ByModelEffort, item)
	}
	return summary, rows.Err()
}
