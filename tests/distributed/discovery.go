package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"

	"jsonstorage/internal/execution/trino"
)

func (j *journal) discover(ctx context.Context, client *trino.Client, name string, s journalStep) error {
	const prefix = "/* jsonstorage-attempt:"
	end := strings.Index(s.SQL, " */\n")
	if end != len(prefix)+64 || !strings.HasPrefix(s.SQL, prefix) || s.SQL != taggedStatement(j.domain, name, s.SQL[end+4:]) || s.Hash != fmt.Sprintf("%x", sha256.Sum256([]byte(s.SQL))) {
		return fmt.Errorf("unbound or corrupt durable attempt; discovery refused")
	}
	id, err := client.FindQuery(ctx, s.SQL)
	if err != nil {
		return err
	}
	return j.observe(ctx, name, s.Epoch, id)
}

type DiscoveryEvidence struct {
	Checks     []string `json:"checks"`
	ChildPosts int      `json:"child_posts"`
	QueryID    string   `json:"discovered_query_id"`
	Snapshot   int64    `json:"recovered_snapshot"`
}

func (p *probe) discoveryFixture(executable string) error {
	e := &DiscoveryEvidence{}
	p.report.Discovery = e
	pass := func(name string) { e.Checks = append(e.Checks, name) }
	domain := p.report.Fixture + "_discovery"
	// A separate table isolates the deliberately unknown commit from all
	// previously-published capability/recovery views.
	dp := &probe{ctx: p.ctx, client: p.client, pg: p.pg, report: p.report, prefix: "lake." + domain, dsn: p.dsn}
	if _, err := p.run("create_discovery_schema", "CREATE SCHEMA "+dp.prefix); err != nil {
		return err
	}
	if _, err := p.run("create_discovery_table", "CREATE TABLE "+dp.table("raw")+" (id BIGINT) WITH (format='PARQUET',format_version=2)"); err != nil {
		return err
	}
	j, err := newJournal(p.ctx, p.pg, domain)
	if err != nil {
		return err
	}
	if err = j.prepare(p.ctx, "raw", "INSERT INTO "+dp.table("raw")+" VALUES (9007199254740993)"); err != nil {
		return err
	}
	cmd := exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", domain, "-fault", "lost-all")
	output, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		return fmt.Errorf("hidden response child: %v: %s", err, output)
	}
	var child struct {
		Posts int `json:"posts"`
		Drops int `json:"dropped_responses"`
	}
	if err = json.Unmarshal(output, &child); err != nil || child.Posts != 1 || child.Drops < 1 {
		return errors.New("missing hidden response evidence")
	}
	e.ChildPosts = child.Posts
	s, err := j.load(p.ctx, "raw")
	if err != nil {
		return err
	}
	if s.QueryID != "" || s.State != "submitting" {
		return errors.New("unknown query identity leaked to journal")
	}
	pass("committed_write_with_no_response_or_query_id")
	if err = j.advance(p.ctx, 1); !errors.Is(err, errOwnership) {
		return errors.New("unknown commit allowed takeover")
	}
	pass("unknown_commit_blocks_takeover_before_reconciliation")
	// New connection, no child memory or proxy-held query ID is consulted.
	db, err := sql.Open("pgx", p.dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	j = &journal{db, domain}
	snapshot, err := dp.recoverStep(j, "raw")
	if err != nil {
		return err
	}
	s, err = j.load(p.ctx, "raw")
	if err != nil || s.QueryID == "" || s.State != "confirmed" {
		return errors.New("discovery not confirmed durably")
	}
	e.QueryID, e.Snapshot = s.QueryID, snapshot
	if err = dp.expect("discovery_exact_content", fmt.Sprintf("SELECT id FROM %s FOR VERSION AS OF %d", dp.table("raw"), snapshot), `[[9007199254740993]]`); err != nil {
		return err
	}
	if err = dp.expect("discovery_one_snapshot", `SELECT count(*) FROM `+dp.prefix+`."raw$snapshots" WHERE summary['trino_query_id']=`+quote(s.QueryID), `[[1]]`); err != nil {
		return err
	}
	pass("exact_attempt_discovery_and_snapshot_without_mutation_replay")
	if again, err := dp.recoverStep(j, "raw"); err != nil || again != snapshot {
		return fmt.Errorf("confirmed recovery changed: %v", err)
	}
	if err = j.advance(p.ctx, 1); err != nil {
		return err
	}
	if _, err = j.reserve(p.ctx, "raw", 1); !errors.Is(err, errOwnership) {
		return errors.New("stale owner admitted after discovery")
	}
	pass("confirmed_recovery_idempotent_and_stale_owner_rejected")
	return nil
}
