package ingest

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
)

// Budget counts requests to one host. Allow returns false when this class
// has reached its share of the ceiling. The ceiling is 90% of the configured
// limit. hostFull is true when even an interactive request must wait.
type Budget interface {
	Allow(ctx context.Context, scope string, limit int64, window time.Duration, class string) (until time.Time, allowed bool, hostFull bool, err error)
}

// Budgets is the shared counter for one namespace. Two connections to the
// same host take from the same row.
type Budgets struct {
	db        *sql.DB
	namespace string
}

// NewBudgets binds the request counter for one namespace.
func NewBudgets(db *sql.DB, namespace string) (*Budgets, error) {
	if db == nil || !progressNamespace.MatchString(namespace) {
		return nil, errors.New("invalid ingest budget")
	}
	return &Budgets{db: db, namespace: namespace}, nil
}

// Allow takes one request or reports when the window opens again.
func (b *Budgets) Allow(ctx context.Context, scope string, limit int64, window time.Duration, class string) (time.Time, bool, bool, error) {
	ceiling := rateCeiling(limit)
	if _, err := shareFor(ceiling, 0, 0, class); b == nil || err != nil || !validScope(scope) || ceiling < 1 || window < time.Second || window > 7*24*time.Hour {
		return time.Time{}, false, false, errors.New("invalid ingest budget")
	}
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return time.Time{}, false, false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.budgets (namespace, scope, window_start, used)
VALUES ($1,$2, transaction_timestamp(), 0) ON CONFLICT DO NOTHING`, b.namespace, scope); err != nil {
		return time.Time{}, false, false, err
	}
	var start, now time.Time
	var used, interactive, syncUsed int64
	if err = tx.QueryRowContext(ctx, `SELECT window_start, used, interactive_used, sync_used, transaction_timestamp()
FROM lake_ingest.budgets WHERE namespace=$1 AND scope=$2 FOR UPDATE`, b.namespace, scope).Scan(&start, &used, &interactive, &syncUsed, &now); err != nil {
		return time.Time{}, false, false, err
	}
	if !now.Before(start.Add(window)) {
		start = now
		used = 0
		interactive = 0
		syncUsed = 0
	}
	used, interactive, syncUsed, allowed, hostFull, err := take(used, interactive, syncUsed, ceiling, class)
	if err != nil {
		return time.Time{}, false, false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_ingest.budgets SET window_start=$3, used=$4, interactive_used=$5, sync_used=$6
WHERE namespace=$1 AND scope=$2`, b.namespace, scope, start, used, interactive, syncUsed); err != nil {
		return time.Time{}, false, false, err
	}
	if err = tx.Commit(); err != nil {
		return time.Time{}, false, false, err
	}
	if !allowed {
		until := start.Add(window)
		if !until.After(time.Now()) {
			until = time.Now().Add(time.Second)
		}
		return until, false, hostFull, nil
	}
	return time.Time{}, true, false, nil
}

func rateCeiling(limit int64) int64 {
	if limit < 1 {
		return 0
	}
	return limit - limit/10
}

func rateReserve(ceiling int64) int64 {
	if ceiling < 5 {
		return 0
	}
	return ceiling / 5
}

func rateFloor(ceiling int64) int64 {
	reserve := rateReserve(ceiling)
	if reserve == 0 {
		return 0
	}
	floor := ceiling / 100
	if floor < 1 {
		floor = 1
	}
	if floor > reserve {
		return reserve
	}
	return floor
}

func shareFor(ceiling, interactive, syncUsed int64, class string) (int64, error) {
	switch class {
	case "interactive":
		return ceiling, nil
	case "sync":
		if interactive == 0 {
			return ceiling - rateFloor(ceiling), nil
		}
		return ceiling - rateReserve(ceiling), nil
	case "background":
		if syncUsed > 0 {
			return 0, nil
		}
		share := ceiling - rateFloor(ceiling) - rateFloor(ceiling)
		if share < 0 {
			return 0, nil
		}
		return share, nil
	default:
		return 0, errors.New("invalid ingest budget")
	}
}

func take(used, interactive, syncUsed, ceiling int64, class string) (int64, int64, int64, bool, bool, error) {
	share, err := shareFor(ceiling, interactive, syncUsed, class)
	if err != nil {
		return used, interactive, syncUsed, false, false, err
	}
	if used >= share {
		return used, interactive, syncUsed, false, used >= ceiling, nil
	}
	used++
	if class == "interactive" {
		interactive++
	}
	if class == "sync" {
		syncUsed++
	}
	return used, interactive, syncUsed, true, false, nil
}

func (p *Proxy) block(ctx context.Context, scope string) (time.Time, error) {
	if p == nil {
		return time.Time{}, nil
	}
	if p.pace != nil {
		until, err := p.pace.Until(ctx, scope)
		if err != nil || until.After(time.Now()) {
			return until, err
		}
	}
	limit, window := p.rateLimit, p.rateWindow
	if limit < 1 {
		if p.learner == nil || p.budget == nil {
			return time.Time{}, nil
		}
		var err error
		limit, window, err = p.learner.Limit(ctx, scope)
		if err != nil {
			return time.Time{}, err
		}
	} else if p.budget == nil {
		return time.Time{}, nil
	}
	class := p.class
	if class == "" {
		class = "sync"
	}
	until, allowed, hostFull, err := p.budget.Allow(ctx, scope, limit, window, class)
	if err != nil || allowed {
		return time.Time{}, err
	}
	if !until.After(time.Now()) {
		until = time.Now().Add(time.Second)
	}
	if hostFull && p.pace != nil {
		if err = p.pace.Set(ctx, scope, until); err != nil {
			return time.Time{}, err
		}
	}
	return until, nil
}

func retrySeconds(until time.Time) int {
	wait := int(time.Until(until).Seconds())
	if wait < 1 {
		return 1
	}
	return wait
}

type memBudget struct {
	mu          sync.Mutex
	used        map[string]int64
	interactive map[string]int64
	syncUsed    map[string]int64
	start       map[string]time.Time
}

func (m *memBudget) Allow(_ context.Context, scope string, limit int64, window time.Duration, class string) (time.Time, bool, bool, error) {
	ceiling := rateCeiling(limit)
	if _, err := shareFor(ceiling, 0, 0, class); err != nil || !validScope(scope) || ceiling < 1 || window < time.Second || window > 7*24*time.Hour {
		return time.Time{}, false, false, errors.New("invalid ingest budget")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.used == nil {
		m.used = map[string]int64{}
		m.interactive = map[string]int64{}
		m.syncUsed = map[string]int64{}
		m.start = map[string]time.Time{}
	}
	now := time.Now()
	if m.start[scope].IsZero() || !now.Before(m.start[scope].Add(window)) {
		m.start[scope] = now
		m.used[scope] = 0
		m.interactive[scope] = 0
		m.syncUsed[scope] = 0
	}
	used, interactive, syncUsed, allowed, hostFull, err := take(m.used[scope], m.interactive[scope], m.syncUsed[scope], ceiling, class)
	if err != nil {
		return time.Time{}, false, false, err
	}
	m.used[scope] = used
	m.interactive[scope] = interactive
	m.syncUsed[scope] = syncUsed
	if !allowed {
		return m.start[scope].Add(window), false, hostFull, nil
	}
	return time.Time{}, true, false, nil
}
