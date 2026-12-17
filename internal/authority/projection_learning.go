package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"jsonstorage/internal/records"
)

// LearningConfig limits one ownership domain. These are admission limits on
// descriptors and active logical artifacts, not bounds on retained Parquet history.
type LearningConfig struct {
	MinUses                                                      int
	MinAge, Cooldown, IdleTTL, TelemetryTimeout                  time.Duration
	MaxEntries, MaxTenantEntries, MinSourceBytes, MaxActiveBytes int
}

func DefaultLearningConfig() LearningConfig {
	return LearningConfig{3, time.Minute, time.Minute, time.Hour, 100 * time.Millisecond, 64, 16, 1024, 32 << 20}
}

type ProjectionLearning struct {
	s   *Store
	cfg LearningConfig
}

// InitializeProjectionLearning is an explicit, additive PostgreSQL migration.
// InitializeLakeProjections is a separate explicit lake migration; neither is
// silently run by readers or supervisors. Run both with feature workers stopped.
func InitializeProjectionLearning(ctx context.Context, s *Store) error {
	if s == nil {
		return ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TABLE `+s.ns+`.projection_learning_control (id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL);
INSERT INTO `+s.ns+`.projection_learning_control VALUES(1,1);
CREATE TABLE `+s.ns+`.projection_workload (
key TEXT PRIMARY KEY,tenant TEXT NOT NULL,descriptor BYTEA NOT NULL,
fingerprint TEXT NOT NULL,built_fingerprint TEXT NOT NULL DEFAULT '',uses BIGINT NOT NULL,
first_used TIMESTAMPTZ NOT NULL,last_used TIMESTAMPTZ NOT NULL,due_at TIMESTAMPTZ NOT NULL,
source_bytes BIGINT NOT NULL,observed_sequence BIGINT NOT NULL,builds BIGINT NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT '');
CREATE INDEX projection_workload_due ON `+s.ns+`.projection_workload(due_at,key);
CREATE INDEX projection_workload_idle ON `+s.ns+`.projection_workload(last_used,key);`)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func OpenProjectionLearning(ctx context.Context, s *Store, c LearningConfig) (*ProjectionLearning, error) {
	if s == nil || c.MinUses < 2 || c.MinUses > 1000 || c.MinAge < time.Millisecond || c.MinAge > time.Hour || c.Cooldown < time.Millisecond || c.Cooldown > time.Hour || c.IdleTTL < c.MinAge || c.IdleTTL < c.Cooldown || c.IdleTTL > 24*time.Hour || c.TelemetryTimeout < time.Millisecond || c.TelemetryTimeout > time.Second || c.MaxEntries < 1 || c.MaxEntries > 64 || c.MaxTenantEntries < 1 || c.MaxTenantEntries > 16 || c.MaxTenantEntries > c.MaxEntries || c.MinSourceBytes < 1 || c.MinSourceBytes > 8<<20 || c.MaxActiveBytes < 1 || c.MaxActiveBytes > 32<<20 {
		return nil, ErrInvalid
	}
	var count, version int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*),coalesce(min(version),0) FROM "+s.ns+".projection_learning_control").Scan(&count, &version); err != nil {
		return nil, err
	}
	if count != 1 || version != 1 {
		return nil, ErrInvariant
	}
	return &ProjectionLearning{s, c}, nil
}

type projectionDescriptor struct {
	Version  int               `json:"version"`
	Tenant   string            `json:"tenant"`
	IDs      []string          `json:"ids"`
	Path     []records.Segment `json:"path"`
	Selector MetadataSelector  `json:"selector,omitempty"`
}

func describeProjection(tenant string, docs []records.SampleRecord, path []records.Segment) (string, []byte, error) {
	if !validID(tenant) || len(docs) < 1 || len(docs) > 1000 || len(path) > records.MaxDepth {
		return "", nil, ErrInvalid
	}
	ids := make([]string, len(docs))
	for i, d := range docs {
		if !validID(d.ID) {
			return "", nil, ErrInvalid
		}
		ids[i] = d.ID
	}
	sort.Strings(ids)
	for i := 1; i < len(ids); i++ {
		if ids[i] == ids[i-1] {
			return "", nil, ErrInvalid
		}
	}
	for _, s := range path {
		if (s.Array && s.Key != "") || len(s.Key) > 2048 {
			return "", nil, ErrInvalid
		}
	}
	d := projectionDescriptor{Version: 1, Tenant: tenant, IDs: ids, Path: append([]records.Segment{}, path...)}
	body, _ := json.Marshal(d)
	if len(body) > 64<<10 {
		return "", nil, ErrCapacity
	}
	return records.Hash(body), body, nil
}

func projectionFingerprint(docs []records.SampleRecord) string {
	return fingerprintRefs(refsForDocs(docs))
}

type projectionRef struct {
	ID       string
	Revision int64
	Hash     string
}

func refsForDocs(docs []records.SampleRecord) []projectionRef {
	refs := make([]projectionRef, len(docs))
	for i, d := range docs {
		refs[i] = projectionRef{d.ID, d.Revision, records.Hash(d.Data)}
	}
	return refs
}

func fingerprintRefs(input []projectionRef) string {
	refs := append([]projectionRef{}, input...)
	sort.Slice(refs, func(i, j int) bool { return refs[i].ID < refs[j].ID })
	b, _ := json.Marshal(refs)
	return records.Hash(b)
}

// observe is called once per successfully executed scope/path per query session,
// never for a proposed/failed plan. Query literals, operators and result values
// are not persisted. Unknown telemetry commits are not retried: demand may be
// undercounted, but correctness and query success do not depend on telemetry.
func (l *ProjectionLearning) observe(ctx context.Context, key string, descriptor []byte, fingerprint string, sourceBytes int, cacheHit bool, sequence int64) error {
	work, cancel := context.WithTimeout(ctx, l.cfg.TelemetryTimeout)
	defer cancel()
	var d projectionDescriptor
	if json.Unmarshal(descriptor, &d) != nil || records.Hash(descriptor) != key {
		return ErrInvalid
	}
	tx, err := l.s.db.BeginTx(work, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err = tx.QueryRowContext(work, "SELECT version FROM "+l.s.ns+".projection_learning_control WHERE id=1 FOR UPDATE").Scan(&version); err != nil {
		return err
	}
	if version != 1 {
		return ErrInvariant
	}
	var exists bool
	if err = tx.QueryRowContext(work, "SELECT EXISTS(SELECT 1 FROM "+l.s.ns+".projection_workload WHERE key=$1)", key).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		var total, tenant int
		if err = tx.QueryRowContext(work, "SELECT count(*),count(*) FILTER(WHERE tenant=$1) FROM "+l.s.ns+".projection_workload", d.Tenant).Scan(&total, &tenant); err != nil {
			return err
		}
		if total >= l.cfg.MaxEntries || tenant >= l.cfg.MaxTenantEntries {
			return ErrCapacity
		}
	}
	_, err = tx.ExecContext(work, `INSERT INTO `+l.s.ns+`.projection_workload AS w
(key,tenant,descriptor,fingerprint,uses,first_used,last_used,due_at,source_bytes,observed_sequence)
VALUES($1,$2,$3,$4,1,clock_timestamp(),clock_timestamp(),clock_timestamp(),$5,$7)
ON CONFLICT(key) DO UPDATE SET
uses=CASE WHEN w.fingerprint<>EXCLUDED.fingerprint THEN 1 WHEN $6 AND w.built_fingerprint=EXCLUDED.fingerprint THEN 0 ELSE least(w.uses+1,1000000) END,
built_fingerprint=CASE WHEN NOT $6 THEN '' ELSE w.built_fingerprint END,
first_used=CASE WHEN w.fingerprint<>EXCLUDED.fingerprint THEN clock_timestamp() ELSE w.first_used END,
fingerprint=EXCLUDED.fingerprint,last_used=clock_timestamp(),source_bytes=EXCLUDED.source_bytes,observed_sequence=EXCLUDED.observed_sequence
WHERE w.observed_sequence<=EXCLUDED.observed_sequence`, key, d.Tenant, descriptor, fingerprint, sourceBytes, cacheHit, sequence)
	if err != nil {
		return err
	}
	return tx.Commit()
}

type promotionTask struct {
	key, tenant, fingerprint string
	descriptor               []byte
	uses                     int64
	lastUsed                 time.Time
	retire                   bool
}

func (l *ProjectionLearning) next(ctx context.Context) (*promotionTask, error) {
	t := &promotionTask{retire: true}
	err := l.s.db.QueryRowContext(ctx, "SELECT key,tenant,descriptor,fingerprint,uses,last_used FROM "+l.s.ns+".projection_workload WHERE last_used<clock_timestamp()-$1*interval '1 microsecond' AND due_at<=clock_timestamp() ORDER BY last_used,key LIMIT 1", l.cfg.IdleTTL.Microseconds()).Scan(&t.key, &t.tenant, &t.descriptor, &t.fingerprint, &t.uses, &t.lastUsed)
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	t.retire = false
	err = l.s.db.QueryRowContext(ctx, "SELECT key,tenant,descriptor,fingerprint,uses,last_used FROM "+l.s.ns+".projection_workload WHERE uses>=$1 AND source_bytes>=$2 AND first_used<=clock_timestamp()-$3*interval '1 microsecond' AND due_at<=clock_timestamp() ORDER BY due_at,key LIMIT 1", l.cfg.MinUses, l.cfg.MinSourceBytes, l.cfg.MinAge.Microseconds()).Scan(&t.key, &t.tenant, &t.descriptor, &t.fingerprint, &t.uses, &t.lastUsed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return t, err
}

// reconcile performs at most one bounded retirement/build per supervisor turn.
// The publisher's existing lake fence serializes it with publication/takeover.
func (l *ProjectionLearning) reconcile(ctx context.Context, p *Publisher) (bool, error) {
	t, err := l.next(ctx)
	if err != nil || t == nil {
		return false, err
	}
	err = p.promoteProjection(ctx, l, *t)
	if errors.Is(err, ErrFenced) || errors.Is(err, ErrInvariant) {
		return false, err
	}
	code := ""
	if err != nil {
		code = "projection_build_deferred"
	}
	// Build failures consume only the observed demand and require cooldown plus
	// new successful query observations; no automatic tight rebuild loop.
	if t.retire && err == nil {
		_, err = l.s.db.ExecContext(ctx, "DELETE FROM "+l.s.ns+".projection_workload WHERE key=$1 AND last_used=$2", t.key, t.lastUsed)
		return err == nil, err
	}
	_, ackErr := l.s.db.ExecContext(ctx, `UPDATE `+l.s.ns+`.projection_workload SET
uses=greatest(uses-$2,0),due_at=clock_timestamp()+$3*interval '1 microsecond',
built_fingerprint=CASE WHEN $4='' THEN $5 ELSE built_fingerprint END,
builds=builds+CASE WHEN $4='' THEN 1 ELSE 0 END,last_error=$4
WHERE key=$1 AND fingerprint=$5`, t.key, t.uses, l.cfg.Cooldown.Microseconds(), code, t.fingerprint)
	return err == nil && ackErr == nil, ackErr
}

// NewLearningSupervisor enables automatic durable promotion on the existing
// publisher owner. No second unfenced lake writer or per-field goroutine exists.
func NewLearningSupervisor(ctx context.Context, p *Publisher, c SupervisorConfig, l *ProjectionLearning) (*Supervisor, error) {
	if l == nil || p == nil || p.Store != l.s {
		return nil, ErrInvalid
	}
	if err := checkProjectionFormat(ctx, p.Lake, l.s.Binding); err != nil {
		return nil, err
	}
	w, err := NewSupervisor(p, c)
	if err != nil {
		return nil, err
	}
	w.learning = l
	return w, nil
}
