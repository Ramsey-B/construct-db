package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Qualification-only bounded acceptance queue. The head lock assigns commit-
// ordered sequences and reserves the WHOLE table pair, not individual slices.
const cohortQueueLimit = 4
const cohortQueueBytes = 1 << 20

var errCohortFull = errors.New("cohort pending budget exhausted")

type cohortChange struct {
	Slice  string `json:"slice"`
	Tenant string `json:"tenant"`
	ID     string `json:"id"`
	Body   string `json:"body"`
	Delete bool   `json:"delete"`
}
type cohortBatch struct {
	Changes         []cohortChange `json:"changes"`
	Added           int            `json:"fixture_added"`
	ReplaceElements int            `json:"fixture_replace_elements"`
	AddedElements   int            `json:"fixture_added_elements,omitempty"`
}

func (b cohortBatch) addedElements() int {
	if b.AddedElements != 0 {
		return b.AddedElements
	}
	return 2 * b.Added
}

func (b cohortBatch) encoded() ([]byte, error) {
	raw, _, err := b.encodedWork()
	return raw, err
}
func (b cohortBatch) encodedWork() ([]byte, int, error) {
	if len(b.Changes) < 2 || len(b.Changes) > 512 || b.Added != len(b.Changes)-2 || b.ReplaceElements < 1 || b.ReplaceElements > 2 || b.AddedElements < 0 || b.AddedElements > 32*b.Added {
		return nil, 0, errors.New("invalid cohort fixture batch")
	}
	seen := map[[2]string]bool{}
	for _, c := range b.Changes {
		key := [2]string{c.Tenant, c.ID}
		if (c.Tenant != "a" && c.Tenant != "b") || len(c.ID) == 0 || len(c.ID) > 128 || (c.Slice != "s0" && c.Slice != "s1" && c.Slice != "s2" && c.Slice != "s3") || seen[key] || len(c.Body) > 4096 {
			return nil, 0, errors.New("invalid cohort fixture change")
		}
		seen[key] = true
	}
	n, err := cohortArrayElements(b) // JSON decoding validates bodies and counts work once.
	if err != nil {
		return nil, 0, err
	} else if n > cohortGroupElements {
		return nil, 0, errCohortGroupBudget
	}
	raw, err := json.Marshal(b)
	if err != nil || len(raw) > 256<<10 {
		return nil, 0, errors.New("cohort batch byte budget")
	}
	return raw, n, nil
}

type cohortQueue struct {
	db     *sql.DB
	domain string
}
type cohortJob struct {
	Seq      int64
	Batch    cohortBatch
	Requests []cohortBatch // contiguous immutable inputs; Batch is legacy singleton input
	Base     map[string]int64
	Journal  string
}
type cohortBacklog struct {
	Pending  int     `json:"pending_batches"`
	Bytes    int64   `json:"pending_bytes"`
	OldestMS float64 `json:"oldest_pending_ms"`
}

func newCohortQueue(ctx context.Context, db *sql.DB, domain string, v map[string]int64) (*cohortQueue, error) {
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS qualification.cohort_heads(
 domain TEXT PRIMARY KEY,next_seq BIGINT NOT NULL DEFAULT 1,published_seq BIGINT NOT NULL DEFAULT 0,
 busy BIGINT NOT NULL DEFAULT 0,pending INTEGER NOT NULL DEFAULT 0,pending_bytes BIGINT NOT NULL DEFAULT 0,view JSONB NOT NULL);
 CREATE TABLE IF NOT EXISTS qualification.cohort_jobs(
 domain TEXT NOT NULL,seq BIGINT NOT NULL,request TEXT NOT NULL,payload JSONB NOT NULL,digest TEXT NOT NULL,bytes BIGINT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('queued','applying','published')),base JSONB,journal TEXT,
 accepted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),started_at TIMESTAMPTZ,published_at TIMESTAMPTZ,
 PRIMARY KEY(domain,seq),UNIQUE(domain,request));
 CREATE TABLE IF NOT EXISTS qualification.cohort_groups(
 domain TEXT NOT NULL,first_seq BIGINT NOT NULL,last_seq BIGINT NOT NULL,
 payload JSONB NOT NULL,digest TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('applying','published')),
 PRIMARY KEY(domain,first_seq));`)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, `INSERT INTO qualification.cohort_heads(domain,view) VALUES($1,$2)`, domain, b)
	return &cohortQueue{db, domain}, err
}
func (q *cohortQueue) enqueue(ctx context.Context, request string, b cohortBatch) (int64, bool, error) {
	if request == "" || len(request) > 128 {
		return 0, false, errors.New("invalid request identity")
	}
	payload, err := b.encoded()
	if err != nil {
		return 0, false, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(payload))
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	var seq, bytes int64
	var pending int
	if err = tx.QueryRowContext(ctx, `SELECT next_seq,pending,pending_bytes FROM qualification.cohort_heads WHERE domain=$1 FOR UPDATE`, q.domain).Scan(&seq, &pending, &bytes); err != nil {
		return 0, false, err
	}
	var existing int64
	var hash string
	err = tx.QueryRowContext(ctx, `SELECT seq,digest FROM qualification.cohort_jobs WHERE domain=$1 AND request=$2`, q.domain, request).Scan(&existing, &hash)
	if err == nil {
		if hash != digest {
			return 0, false, errors.New("immutable request payload differs")
		}
		return existing, true, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}
	if pending >= cohortQueueLimit || bytes+int64(len(payload)) > cohortQueueBytes {
		return 0, false, errCohortFull
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.cohort_jobs(domain,seq,request,payload,digest,bytes,state) VALUES($1,$2,$3,$4,$5,$6,'queued')`, q.domain, seq, request, payload, digest, len(payload)); err != nil {
		return 0, false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.cohort_heads SET next_seq=next_seq+1,pending=pending+1,pending_bytes=pending_bytes+$2 WHERE domain=$1`, q.domain, len(payload)); err != nil {
		return 0, false, err
	}
	return seq, false, tx.Commit()
}
func (q *cohortQueue) claim(ctx context.Context) (job cohortJob, err error) {
	return q.claimGroup(ctx, 1)
}
func (q *cohortQueue) claimGroup(ctx context.Context, maxRequests int) (job cohortJob, err error) {
	if maxRequests < 1 || maxRequests > cohortQueueLimit {
		return job, errors.New("invalid group request budget")
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return job, err
	}
	defer tx.Rollback()
	var busy, published int64
	var base []byte
	if err = tx.QueryRowContext(ctx, `SELECT busy,published_seq,view FROM qualification.cohort_heads WHERE domain=$1 FOR UPDATE`, q.domain).Scan(&busy, &published, &base); err != nil {
		return job, err
	}
	if busy != 0 {
		return job, errOwnership
	}
	rows, err := tx.QueryContext(ctx, `SELECT seq,payload FROM qualification.cohort_jobs WHERE domain=$1 AND state='queued' ORDER BY seq LIMIT $2`, q.domain, maxRequests)
	if err != nil {
		return job, err
	}
	job.Seq = published + 1
	for rows.Next() {
		var seq int64
		var payload []byte
		var batch cohortBatch
		if err = rows.Scan(&seq, &payload); err != nil {
			rows.Close()
			return job, err
		}
		if seq != job.Seq+int64(len(job.Requests)) {
			rows.Close()
			return job, errors.New("noncontiguous cohort publication")
		}
		if err = json.Unmarshal(payload, &batch); err != nil {
			rows.Close()
			return job, err
		}
		candidate := append(append([]cohortBatch(nil), job.Requests...), batch)
		if err = cohortGroupBudget(candidate); err != nil {
			if errors.Is(err, errCohortGroupBudget) && len(job.Requests) > 0 {
				break
			}
			rows.Close()
			return job, err
		}
		job.Requests = candidate
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return job, err
	}
	rows.Close()
	if len(job.Requests) == 0 {
		return job, sql.ErrNoRows
	}
	if _, _, err = job.effective(); err != nil {
		return job, err
	}
	if err = json.Unmarshal(base, &job.Base); err != nil {
		return job, err
	}
	job.Journal = fmt.Sprintf("%s_group%d_%d", q.domain, job.Seq, job.through())
	payload, digest, err := job.identity()
	if err != nil {
		return job, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.cohort_groups VALUES($1,$2,$3,$4,$5,'applying')`, q.domain, job.Seq, job.through(), payload, digest); err != nil {
		return job, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.cohort_jobs SET state='applying',base=$3,journal=$4,started_at=clock_timestamp() WHERE domain=$1 AND seq BETWEEN $2 AND $5 AND state='queued'`, q.domain, job.Seq, base, job.Journal, job.through())
	if err = cohortRows(res, err, len(job.inputs())); err != nil {
		return job, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.cohort_heads SET busy=$2 WHERE domain=$1`, q.domain, job.Seq); err != nil {
		return job, err
	}
	return job, tx.Commit()
}
func (q *cohortQueue) current(ctx context.Context) (seq int64, v map[string]int64, err error) {
	var b []byte
	err = q.db.QueryRowContext(ctx, `SELECT published_seq,view FROM qualification.cohort_heads WHERE domain=$1`, q.domain).Scan(&seq, &b)
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	return
}
func (q *cohortQueue) backlog(ctx context.Context) (out cohortBacklog, err error) {
	err = q.db.QueryRowContext(ctx, `SELECT pending,pending_bytes,coalesce((SELECT extract(epoch FROM clock_timestamp()-min(accepted_at))*1000 FROM qualification.cohort_jobs WHERE domain=$1 AND state<>'published'),0) FROM qualification.cohort_heads WHERE domain=$1`, q.domain).Scan(&out.Pending, &out.Bytes, &out.OldestMS)
	return
}
func (q *cohortQueue) activate(ctx context.Context, job cohortJob, j *journal, v map[string]int64) error {
	batch, _, err := job.effective()
	if err != nil {
		return err
	}
	if v["raw"] <= 0 || v["items"] <= 0 || v["source_raw"] != v["raw"] || v["added"] != job.Base["added"]+int64(batch.Added) || v["added_items"] != cohortAddedItems(job.Base)+int64(batch.addedElements()) || v["replace_elements"] != int64(batch.ReplaceElements) {
		return errIncompleteProjection
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var busy, published int64
	if err = tx.QueryRowContext(ctx, `SELECT busy,published_seq FROM qualification.cohort_heads WHERE domain=$1 FOR UPDATE`, q.domain).Scan(&busy, &published); err != nil {
		return err
	}
	if busy != job.Seq || published+1 != job.Seq || j.domain != job.Journal {
		return errOwnership
	}
	var digest string
	var through int64
	if err = tx.QueryRowContext(ctx, `SELECT last_seq,digest FROM qualification.cohort_groups WHERE domain=$1 AND first_seq=$2 AND state='applying'`, q.domain, job.Seq).Scan(&through, &digest); err != nil {
		return err
	}
	_, actualDigest, err := job.identity()
	if err != nil {
		return err
	}
	if through != job.through() || digest != actualDigest {
		return errors.New("immutable group selection differs")
	}
	if err = j.guard(ctx, tx, 1, map[string]int64{"raw": v["raw"], "items": v["items"]}); err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var bytes int64
	var count int
	if err = tx.QueryRowContext(ctx, `WITH changed AS (UPDATE qualification.cohort_jobs SET state='published',published_at=statement_timestamp() WHERE domain=$1 AND seq BETWEEN $2 AND $3 AND journal=$4 AND state='applying' RETURNING bytes) SELECT count(*),coalesce(sum(bytes),0) FROM changed`, q.domain, job.Seq, job.through(), job.Journal).Scan(&count, &bytes); err != nil {
		return err
	}
	if count != len(job.inputs()) {
		return errors.New("incomplete group activation")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.cohort_groups SET state='published' WHERE domain=$1 AND first_seq=$2`, q.domain, job.Seq); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.views VALUES($1,$2,$3)`, q.domain, job.through(), b); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.cohort_heads SET published_seq=$2,view=$3,busy=0,pending=pending-$5,pending_bytes=pending_bytes-$4 WHERE domain=$1 AND pending>=$5 AND pending_bytes>=$4`, q.domain, job.through(), b, bytes, count)
	if err = exactlyOne(res, err); err != nil {
		return err
	}
	return tx.Commit()
}

func cohortScope(b cohortBatch, alias string) string {
	// Preserve exact (slice, tenant, id) membership while factoring repeated
	// partition/tenant predicates. Independent IN lists would admit crossed keys.
	// First-seen ordering keeps journaled SQL deterministic across compilations.
	type group struct {
		slice, tenant string
		ids           []string
	}
	var groups []group
	positions := map[[2]string]int{}
	for _, c := range b.Changes {
		key := [2]string{c.Slice, c.Tenant}
		index, exists := positions[key]
		if !exists {
			index = len(groups)
			positions[key] = index
			groups = append(groups, group{slice: c.Slice, tenant: c.Tenant})
		}
		groups[index].ids = append(groups[index].ids, quote(c.ID))
	}
	if len(groups) == 0 {
		return "false"
	}
	var keys []string
	for _, g := range groups {
		keys = append(keys, "("+alias+"slice="+quote(g.slice)+" AND "+alias+"tenant="+quote(g.tenant)+" AND "+alias+"id IN ("+strings.Join(g.ids, ",")+"))")
	}
	return "(" + strings.Join(keys, " OR ") + ")"
}
func cohortRawSQL(table string, job cohortJob) (string, error) {
	return cohortRawSQLInput(table, job, false)
}
func cohortRawSQLInput(table string, job cohortJob, packed bool) (string, error) {
	return cohortRawSQLMode(table, job, packed, false)
}
func cohortRawSQLMode(table string, job cohortJob, packed, receipt bool) (string, error) {
	batch, revisions, err := job.effective()
	if err != nil {
		return "", err
	}
	if job.Seq < 1 {
		return "", errors.New("missing cohort revision")
	}
	var rows []string
	for i, c := range batch.Changes {
		rows = append(rows, fmt.Sprintf("(%s,%s,%s,BIGINT '%d',%s,%t)", quote(c.Slice), quote(c.Tenant), quote(c.ID), revisions[i], quote(c.Body), c.Delete))
	}
	source := "VALUES " + strings.Join(rows, ",")
	if packed {
		input := make([]cohortPackedRow, 0, len(batch.Changes))
		for i, c := range batch.Changes {
			input = append(input, cohortPackedRow{c.Slice, c.Tenant, c.ID, revisions[i], c.Body, c.Delete})
		}
		source, err = cohortPackedInput(input)
		if err != nil {
			return "", err
		}
	}
	target := cohortScope(batch, "t.")
	if receipt {
		hash, err := cohortReceiptHash(job, "raw", 0)
		if err != nil {
			return "", err
		}
		source = "SELECT * FROM (" + source + ") UNION ALL SELECT '__receipt','','commit',BIGINT '" + fmt.Sprint(job.through()) + "'," + quote(cohortRawMarker(hash)) + ",false"
		target = "(" + target + " OR " + cohortMarkerScope("t.") + ")"
	}
	return "MERGE INTO " + table + " t USING (" + source + `) s(slice,tenant,id,revision,body,deleted)
 ON t.slice=s.slice AND t.tenant=s.tenant AND t.id=s.id AND ` + target + `
 WHEN MATCHED AND s.deleted THEN DELETE
 WHEN MATCHED THEN UPDATE SET revision=s.revision,body=s.body
 WHEN NOT MATCHED AND NOT s.deleted THEN INSERT(slice,tenant,id,revision,body) VALUES(s.slice,s.tenant,s.id,s.revision,s.body)`, nil
}
func (p *probe) cohortArraySQL(job cohortJob, raw int64) (string, error) {
	return p.cohortArraySQLMode(job, raw, false)
}
func (p *probe) cohortArraySQLMode(job cohortJob, raw int64, receipt bool) (string, error) {
	batch, _, err := job.effective()
	if err != nil {
		return "", err
	}
	scope := cohortScope(batch, "")
	target, marker := cohortScope(batch, "t."), ""
	if receipt {
		hash, err := cohortReceiptHash(job, "items", raw)
		if err != nil {
			return "", err
		}
		marker = " UNION ALL SELECT '__receipt','','commit',BIGINT '0',BIGINT '" + fmt.Sprint(job.through()) + "'," + quote(hash) + "," + quote(fmt.Sprint(raw)) + ",CAST(NULL AS DECIMAL(30,2)),false"
		target = "(" + target + " OR " + cohortMarkerScope("t.") + ")"
	}
	return "MERGE INTO " + p.table("items") + ` t USING (
 WITH old_rows AS (SELECT slice,tenant,id,ordinal FROM ` + fmt.Sprintf("%s FOR VERSION AS OF %d WHERE %s", p.table("items"), job.Base["items"], scope) + `),
 new_rows AS (` + p.nativeProjection(map[string]int64{"raw": raw}, cohortScope(batch, "r.")) + `)
 SELECT coalesce(n.slice,o.slice) slice,coalesce(n.tenant,o.tenant) tenant,coalesce(n.id,o.id) id,coalesce(n.ordinal,o.ordinal) ordinal,
 n.revision,n.label,n.version,n.price,n.id IS NULL deleted FROM old_rows o FULL OUTER JOIN new_rows n ON o.slice=n.slice AND o.tenant=n.tenant AND o.id=n.id AND o.ordinal=n.ordinal` + marker + `
 ) s ON t.slice=s.slice AND t.tenant=s.tenant AND t.id=s.id AND t.ordinal=s.ordinal AND ` + target + `
 WHEN MATCHED AND s.deleted THEN DELETE
 WHEN MATCHED THEN UPDATE SET revision=s.revision,label=s.label,version=s.version,price=s.price
 WHEN NOT MATCHED AND NOT s.deleted THEN INSERT(slice,tenant,id,revision,ordinal,label,version,price) VALUES(s.slice,s.tenant,s.id,s.revision,s.ordinal,s.label,s.version,s.price)`, nil
}
