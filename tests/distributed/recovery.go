package distributed

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"sync/atomic"
	"time"

	"jsonstorage/internal/execution/trino"
)

const localTrino = "http://127.0.0.1:18083"
const localCatalog = "postgres://distributed:local-distributed-only@127.0.0.1:15434/distributed?sslmode=disable"

type RecoveryEvidence struct {
	Checks            []string `json:"checks"`
	ChildPosts        int      `json:"lost_terminal_child_posts"`
	RecoveredQuery    string   `json:"recovered_query_id"`
	RecoveredSnapshot int64    `json:"recovered_snapshot"`
	InterruptedState  string   `json:"interrupted_query_state"`
	ElapsedMS         int64    `json:"elapsed_ms"`
}

// RecoveryChild is only invoked by the disposable local probe executable. It
// terminates before writing the confirmed outcome; it is not a publisher daemon.
func RecoveryChild(domain, mode string) int {
	if mode == "cohort-resume" {
		return cohortResumeChild(domain)
	}
	step, epoch := "raw", int64(1)
	if mode == "cohort-lost-all-items" {
		step, mode = "items", "lost-all"
	}
	if mode == "lost-all-items" {
		step, epoch, mode = "items", 2, "lost-all"
	}
	if !regexp.MustCompile(`^dq_[0-9]+(_unknown|_inflight|_discovery|_receipt|_cohort[0-9]+_group[0-9]+_[0-9]+)?$`).MatchString(domain) || (mode != "lost-terminal" && mode != "lost-first" && mode != "pause-after-id" && mode != "lost-all") {
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", localCatalog)
	if err != nil {
		return 2
	}
	defer db.Close()
	j := &journal{db, domain}
	statement, err := j.reserve(ctx, step, epoch)
	if err != nil {
		return 3
	}
	target, _ := url.Parse(localTrino)
	proxy := httputil.NewSingleHostReverseProxy(target)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		r.Host = target.Host
		// The pinned local Trino profile does not trust forwarded headers.
		r.Header["X-Forwarded-For"] = nil
		r.Header.Del("Accept-Encoding")
	}
	var posts, drops atomic.Int32
	var paused atomic.Bool
	var proxyError atomic.Value
	var server *httptest.Server
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method == http.MethodPost {
			posts.Add(1)
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
		resp.Body.Close()
		if err != nil || len(b) > 2<<20 {
			return errors.New("fault proxy response budget")
		}
		if mode == "lost-all" && resp.Request.Method == http.MethodPost {
			if err := drainHiddenResponse(ctx, target, b); err != nil {
				return err
			}
			drops.Add(1)
			return errors.New("injected loss of all responses after remote completion")
		}
		var page map[string]json.RawMessage
		if err = json.Unmarshal(b, &page); err != nil {
			return fmt.Errorf("proxy response status %d: %.200q: %w", resp.StatusCode, b, err)
		}
		var stats struct{ State string }
		_ = json.Unmarshal(page["stats"], &stats)
		if mode == "pause-after-id" && resp.Request.Method == http.MethodGet && (stats.State == "RUNNING" || stats.State == "FINISHING") && paused.CompareAndSwap(false, true) {
			fmt.Println("query-recorded")
			var barrier [1]byte
			if _, err := os.Stdin.Read(barrier[:]); err != nil {
				return err
			}
		}
		if (mode == "lost-first" && resp.Request.Method == http.MethodPost) || (mode == "lost-terminal" && stats.State == "FINISHED") {
			drops.Add(1)
			return errors.New("injected response loss")
		}
		var next string
		if json.Unmarshal(page["nextUri"], &next) == nil && next != "" {
			u, err := url.Parse(next)
			if err != nil || u.Scheme != target.Scheme || u.Host != target.Host {
				return errors.New("unexpected upstream continuation")
			}
			origin, _ := url.Parse(server.URL)
			u.Scheme, u.Host = origin.Scheme, origin.Host
			page["nextUri"], _ = json.Marshal(u.String())
		}
		b, err = json.Marshal(page)
		resp.Body = io.NopCloser(bytes.NewReader(b))
		resp.ContentLength = int64(len(b))
		resp.Header.Set("Content-Length", fmt.Sprint(len(b)))
		return err
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		proxyError.Store(err.Error())
		// Close the actual downstream TCP connection without a response. A lost
		// terminal GET can be retried by net/http; every such response is dropped.
		conn, _, e := w.(http.Hijacker).Hijack()
		if e == nil {
			conn.Close()
		}
	}
	server = httptest.NewServer(proxy)
	defer server.Close()
	c, _ := trino.New(server.URL)
	result, queryErr := c.QueryObserved(ctx, statement, func(id string) error {
		if err := j.observe(ctx, step, epoch, id); err != nil {
			return err
		}
		return nil
	})
	if queryErr == nil || drops.Load() == 0 || posts.Load() != 1 {
		fmt.Printf("fault barrier not reached: posts=%d drops=%d query=%s error=%v proxy=%v\n", posts.Load(), drops.Load(), result.ID, queryErr, proxyError.Load())
		return 4
	}
	if mode == "lost-terminal" && result.ID == "" {
		return 5
	}
	if (mode == "lost-first" || mode == "lost-all") && result.ID != "" {
		return 6
	}
	// The parent reaps this process before opening a new recovery connection.
	// No step confirmation or table retry is performed in this child.
	fmt.Printf("{\"posts\":%d,\"dropped_responses\":%d}\n", posts.Load(), drops.Load())
	return 86
}

func (p *probe) recovery(executable string) error {
	at := time.Now()
	evidence := &RecoveryEvidence{}
	p.report.Recovery = evidence
	defer func() { evidence.ElapsedMS = time.Since(at).Milliseconds() }()
	pass := func(name string) { evidence.Checks = append(evidence.Checks, name) }
	j, err := newJournal(p.ctx, p.pg, p.report.Fixture)
	if err != nil {
		return err
	}
	statements := map[string]string{
		"raw":    `UPDATE ` + p.table("raw") + ` SET revision=4,body='{"account":"acct1","owner":"u1","items":[]}' WHERE tenant='a' AND id='r2' AND revision=3`,
		"items":  `DELETE FROM ` + p.table("items") + ` WHERE tenant='a' AND parent_id='r2'`,
		"people": `UPDATE ` + p.table("people") + ` SET department='post-recovery' WHERE tenant='a' AND id='p1'`,
	}
	for name, statement := range statements {
		if err = j.prepare(p.ctx, name, statement); err != nil {
			return err
		}
	}
	if err = j.prepare(p.ctx, "raw", statements["raw"]); err != nil {
		return err
	}
	if err = j.prepare(p.ctx, "raw", "SELECT 1"); err == nil {
		return errors.New("changed prepared job accepted")
	}
	pass("immutable_prepared_job")
	cmd := exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", j.domain, "-fault", "lost-terminal")
	output, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		return fmt.Errorf("fault child did not reach expected exit: %v: %s", err, output)
	}
	var child struct {
		Posts int `json:"posts"`
		Drops int `json:"dropped_responses"`
	}
	if err = json.Unmarshal(output, &child); err != nil || child.Posts != 1 || child.Drops < 1 {
		return errors.New("missing response-loss evidence")
	}
	evidence.ChildPosts = child.Posts
	pass("lost_terminal_response_and_writer_exit")
	if err = j.advance(p.ctx, 1); !errors.Is(err, errOwnership) {
		return errors.New("unreconciled takeover accepted")
	}
	if _, err = j.reserve(p.ctx, "items", 1); !errors.Is(err, errOwnership) {
		return errors.New("new write admitted before reconciliation")
	}
	pass("unreconciled_domain_blocks_new_writes_and_takeover")
	old, err := p.current()
	if err != nil {
		return err
	}
	if err = p.verify("crashed_writer_old_view", old, 1, 1, 1, `[["security",1]]`); err != nil {
		return err
	}
	// A different connection/publisher object recovers only persisted state.
	reopened, err := sql.Open("pgx", p.dsn)
	if err != nil {
		return err
	}
	defer reopened.Close()
	j = &journal{reopened, p.report.Fixture}
	v := map[string]int64{}
	if v["raw"], err = p.recoverStep(j, "raw"); err != nil {
		return err
	}
	s, err := j.load(p.ctx, "raw")
	if err != nil {
		return err
	}
	evidence.RecoveredQuery, evidence.RecoveredSnapshot = s.QueryID, s.Snapshot
	if again, e := p.recoverStep(j, "raw"); e != nil || again != v["raw"] {
		return fmt.Errorf("recovery replay differs: %v", e)
	}
	if err = p.expect("one_commit_for_recovered_query", `SELECT count(*) FROM `+p.prefix+`."raw$snapshots" WHERE summary['trino_query_id']=`+quote(s.QueryID), `[[1]]`); err != nil {
		return err
	}
	pass("recover_exact_snapshot_without_resubmission")
	if err = j.advance(p.ctx, 1); err != nil {
		return err
	}
	if _, err = j.reserve(p.ctx, "items", 1); !errors.Is(err, errOwnership) {
		return errors.New("stale writer reserved a new statement")
	}
	if err = j.observe(p.ctx, "raw", 1, s.QueryID); !errors.Is(err, errOwnership) {
		return errors.New("stale writer changed query identity")
	}
	pass("old_epoch_rejected_after_terminal_reconciliation")
	for _, name := range []string{"items", "people"} {
		if v[name], err = p.journalWrite(j, name, 2); err != nil {
			return err
		}
	}
	p.publicationGuard = func(tx *sql.Tx, vector map[string]int64) error { return j.guard(p.ctx, tx, 1, vector) }
	if err = p.publish(4, v); !errors.Is(err, errOwnership) {
		return fmt.Errorf("stale publisher not rejected: %v", err)
	}
	pass("stale_epoch_cannot_activate_view")
	p.publicationGuard = func(tx *sql.Tx, vector map[string]int64) error { return j.guard(p.ctx, tx, 2, vector) }
	if err = p.publish(4, v); err != nil {
		return err
	}
	p.report.Snapshots = append(p.report.Snapshots, v)
	published, err := p.current()
	if err != nil {
		return err
	}
	if err = p.verify("recovered_published_view", published, 0, 0, 0, `[]`); err != nil {
		return err
	}
	if err = p.verify("recovery_retained_previous", old, 1, 1, 1, `[["security",1]]`); err != nil {
		return err
	}
	pass("complete_view_published_with_old_view_retained")
	// Independent domains/tables prevent the deliberately unresolved operations
	// from contaminating the recovered domain. They remain blocked, not reset.
	for _, fault := range []string{"unknown", "inflight"} {
		if _, err = p.run("create_"+fault, `CREATE TABLE `+p.table(fault)+` (id BIGINT) WITH (format='PARQUET',format_version=2)`); err != nil {
			return err
		}
		other, err := newJournal(p.ctx, p.pg, p.report.Fixture+"_"+fault)
		if err != nil {
			return err
		}
		if err = other.prepare(p.ctx, "raw", `INSERT INTO `+p.table(fault)+` VALUES (1)`); err != nil {
			return err
		}
		if fault == "unknown" {
			cmd = exec.CommandContext(p.ctx, executable, "-disposable", "-recovery-child", other.domain, "-fault", "lost-first")
			output, err = cmd.Output()
			if !errors.As(err, &exit) || exit.ExitCode() != 86 {
				return fmt.Errorf("lost-first child: %v", err)
			}
			if err = json.Unmarshal(output, &child); err != nil || child.Posts != 1 || child.Drops < 1 {
				return errors.New("missing first-response loss evidence")
			}
			if _, err = p.recoverStep(other, "raw"); !errors.Is(err, errUnknown) {
				return errors.New("unknown query was replayed or released")
			}
		} else {
			if err = p.killPausedWriter(executable, other); err != nil {
				return err
			}
		}
		if err = other.advance(p.ctx, 1); !errors.Is(err, errOwnership) {
			return errors.New("uncertain operation allowed takeover")
		}
		if _, err = other.reserve(p.ctx, "raw", 1); !errors.Is(err, errOwnership) {
			return errors.New("uncertain operation allowed replay")
		}
		pass(fault + "_operation_stays_blocked_without_blind_replay")
	}
	return nil
}

func (p *probe) killPausedWriter(executable string, j *journal) error {
	ctx, cancel := context.WithTimeout(p.ctx, 15*time.Second)
	defer cancel()
	// Stall only this fixture table's catalog commit. Killing the Go process
	// cannot fence a Trino statement that is already executing remotely.
	lock, err := p.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer lock.Rollback()
	var exists int
	if err = lock.QueryRowContext(ctx, `SELECT 1 FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name='inflight' FOR UPDATE`, p.report.Fixture).Scan(&exists); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, executable, "-disposable", "-recovery-child", j.domain, "-fault", "pause-after-id")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer stdin.Close()
	if err = cmd.Start(); err != nil {
		return err
	}
	reaped := false
	defer func() {
		if !reaped {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "query-recorded\n" {
		return fmt.Errorf("writer did not reach query-ID barrier: %v", err)
	}
	s, err := j.load(p.ctx, "raw")
	if err != nil || s.QueryID == "" {
		return errors.New("inflight query identity not durable")
	}
	state, err := p.client.State(p.ctx, s.QueryID)
	if err != nil {
		return err
	}
	if state == "FINISHED" || state == "FAILED" {
		return errors.New("inflight fixture reached terminal state before interruption")
	}
	p.report.Recovery.InterruptedState = state
	if err = j.advance(p.ctx, 1); !errors.Is(err, errOwnership) {
		return errors.New("live writer takeover accepted")
	}
	if err = cmd.Process.Kill(); err != nil {
		return err
	}
	err = cmd.Wait()
	reaped = true
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return fmt.Errorf("writer kill was not observed: %v", err)
	}
	return nil
}
