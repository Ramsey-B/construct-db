package architecture

// Qualification-only, serialized owner. This exercises a physically segmented
// lifecycle, not a production publisher or a replacement for the capacity test.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

const segmentCount = 8
const segmentRows = 128
const segmentHotRows = 4
const segmentImageBytes = 4096
const segmentGenerations = 3
const segmentReceipts = 512

// Cold generations remain independently replaceable. Hot versions from all
// segments share tenant partitions; the union is logical, never another copy.
const segmentRawRelation = "(SELECT * FROM lake.segment_raw UNION ALL SELECT * FROM lake.segment_hot_raw)"
const segmentMemberRelation = "(SELECT * FROM lake.segment_members UNION ALL SELECT * FROM lake.segment_hot_members)"

type segmentStore struct {
	db       *sql.DB
	tenant   string
	catalog  scaleCatalog
	index    elementIndex
	rowLimit int64
	hotLimit int64
	parts    int
	guard    *segmentBarrier
	trace    func(int, segmentState, *sql.Tx, func() error) error
	// Qualification-only ablation; never changes the layout or visibility rules.
	unpruned   bool
	readTiming func(string, time.Duration)
}
type segmentState struct{ Generation, Head, BaseRows, HotRows int64 }

func (s segmentStore) limits() (int64, int64) {
	if s.rowLimit == 0 && s.hotLimit == 0 {
		return segmentRows, segmentHotRows
	}
	return s.rowLimit, s.hotLimit
}

type segmentRecord struct {
	ID      string          `json:"id"`
	Data    json.RawMessage `json:"data"`
	Deleted bool            `json:"deleted"`
}

func segmentFor(id string) int { h := sha256.Sum256([]byte(id)); return int(h[0]) % segmentCount }
func (s segmentStore) partCount() int {
	if s.parts == 0 {
		return segmentCount
	}
	return s.parts
}
func (s segmentStore) partFor(id string) int {
	h := sha256.Sum256([]byte(id))
	return int(h[0]) % s.partCount()
}

func (s segmentStore) init(ctx context.Context, seed []segmentRecord) error {
	rows, hot := s.limits()
	if s.partCount() < 1 || s.partCount() > 256 || rows < 1 || rows > 131072 || hot < 1 || hot > 256 || s.tenant == "" || int64(len(seed)) > int64(s.partCount())*rows {
		return authority.ErrInvalid
	}
	seen := map[string]bool{}
	counts := make([]int, s.partCount())
	for _, r := range seed {
		if r.ID == "" || len(r.ID) > 256 || seen[r.ID] || r.Deleted || len(r.Data) > segmentImageBytes || !json.Valid(r.Data) {
			return authority.ErrInvalid
		}
		seen[r.ID] = true
		counts[s.partFor(r.ID)]++
		if int64(counts[s.partFor(r.ID)]) > rows {
			return authority.ErrInvalid
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{
		"CREATE TABLE lake.segment_manifest(tenant VARCHAR,segment INTEGER,generation BIGINT,head BIGINT,base_rows BIGINT,hot_rows BIGINT,layout VARCHAR)",
		"CREATE TABLE lake.segment_generations(tenant VARCHAR,segment INTEGER,generation BIGINT,floor BIGINT,head BIGINT,fingerprint VARCHAR)",
		"CREATE TABLE lake.segment_leases(tenant VARCHAR,lease VARCHAR,segment INTEGER,generation BIGINT,head BIGINT)",
		"CREATE TABLE lake.segment_receipts(tenant VARCHAR,request VARCHAR,digest VARCHAR,revision BIGINT)",
		"CREATE TABLE lake.segment_raw(tenant VARCHAR,segment INTEGER,generation BIGINT,is_base BOOLEAN,revision BIGINT,id VARCHAR,deleted BOOLEAN,data VARCHAR,doc STRUCT(account VARCHAR,owner VARCHAR,payload VARCHAR,items STRUCT(label VARCHAR,state VARCHAR)[]))",
		"CREATE TABLE lake.segment_members(tenant VARCHAR,segment INTEGER,generation BIGINT,revision BIGINT,id VARCHAR,label VARCHAR,state VARCHAR,account VARCHAR,owner VARCHAR,is_base BOOLEAN,generation_key VARCHAR)",
		"CREATE TABLE lake.segment_hot_raw AS SELECT * FROM lake.segment_raw WHERE false",
		"CREATE TABLE lake.segment_hot_members AS SELECT * FROM lake.segment_members WHERE false",
	} {
		if _, err = tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	var engine string
	if err = tx.QueryRowContext(ctx, "SELECT type FROM duckdb_databases() WHERE database_name='lake'").Scan(&engine); err != nil {
		return err
	}
	if engine == "ducklake" {
		for _, table := range []string{"segment_raw", "segment_members"} {
			partition := "(tenant,segment,generation)"
			if table == "segment_members" {
				partition = "(tenant,segment,generation_key)"
			}
			if _, err = tx.ExecContext(ctx, "ALTER TABLE lake."+table+" SET PARTITIONED BY "+partition); err != nil {
				return err
			}
		}
		for _, table := range []string{"segment_hot_raw", "segment_hot_members"} {
			if _, err = tx.ExecContext(ctx, "ALTER TABLE lake."+table+" SET PARTITIONED BY (tenant)"); err != nil {
				return err
			}
		}
	} else if engine != "duckdb" {
		return authority.ErrInvariant
	}
	for part := 0; part < s.partCount(); part++ {
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.segment_manifest VALUES (?,?,1,1,?,0,'segment-v2')", s.tenant, part, counts[part]); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.segment_generations VALUES (?,?,1,1,1,?)", s.tenant, part, s.fingerprint()); err != nil {
			return err
		}
	}
	for _, r := range seed {
		if err = s.insert(ctx, tx, s.partFor(r.ID), 1, 1, true, r); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s segmentStore) state(ctx context.Context, tx *sql.Tx, part int) (segmentState, error) {
	var m segmentState
	var n int
	var layout string
	err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(max(generation),0),coalesce(max(head),0),coalesce(max(base_rows),-1),coalesce(max(hot_rows),-1),coalesce(max(layout),'') FROM lake.segment_manifest WHERE tenant=? AND segment=?`, s.tenant, part).Scan(&n, &m.Generation, &m.Head, &m.BaseRows, &m.HotRows, &layout)
	if err != nil {
		return m, err
	}
	rows, hot := s.limits()
	if n != 1 || layout != "segment-v2" || m.Generation < 1 || m.Head < 1 || m.BaseRows < 0 || m.BaseRows > rows || m.HotRows < 0 || m.HotRows > hot {
		return m, authority.ErrInvariant
	}
	if err = s.coverage(ctx, tx, part, m.Generation, m.Head); err != nil {
		return m, err
	}
	return m, nil
}

func (s segmentStore) insert(ctx context.Context, tx *sql.Tx, part int, gen, rev int64, base bool, r segmentRecord) error {
	raw, members := "segment_raw", "segment_members"
	if !base {
		raw, members = "segment_hot_raw", "segment_hot_members"
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO lake.`+raw+` SELECT ?,?,?,?,?,?,?,?,json_transform(?,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}')`, s.tenant, part, gen, base, rev, r.ID, r.Deleted, string(r.Data), string(r.Data))
	if err != nil {
		return err
	}
	// Complete same-element tuple; duplicates collapse only within one parent
	// version. Different tuples and revisions are never coalesced.
	_, err = tx.ExecContext(ctx, `INSERT INTO lake.`+members+` SELECT DISTINCT tenant,segment,generation,revision,id,u.item.label,u.item.state,doc.account,doc.owner,is_base,generation::VARCHAR||'/'||segment::VARCHAR FROM lake.`+raw+`,UNNEST(doc.items) AS u(item) WHERE tenant=? AND segment=? AND generation=? AND id=? AND revision=? AND NOT deleted`, s.tenant, part, gen, r.ID, rev)
	return err
}

// Fixed server-generated identifiers; all tenant, segment, generation and head
// values are bound. Old bases are NEVER stacked under a new base generation.
func segmentCurrent() string {
	return `WITH hot_ranked AS (
 SELECT *,row_number() OVER (PARTITION BY id ORDER BY revision DESC) AS rank
 FROM lake.segment_hot_raw WHERE tenant=$1 AND segment=$2 AND generation=$3 AND NOT is_base AND revision<=$4
), heads AS MATERIALIZED (SELECT * EXCLUDE(rank) FROM hot_ranked WHERE rank=1), current_records AS (
 SELECT b.* FROM lake.segment_raw b ANTI JOIN heads h ON b.id=h.id
 WHERE b.tenant=$1 AND b.segment=$2 AND b.generation=$3 AND b.is_base AND NOT b.deleted
 UNION ALL SELECT * FROM heads WHERE NOT deleted
) `
}

func (s segmentStore) collect(ctx context.Context, tx *sql.Tx, part int, active int64) error {
	// At most one retired generation per owner-loop turn. This is logical
	// retirement only: DuckLake snapshot/file expiration is deliberately absent.
	var gen int64
	err := tx.QueryRowContext(ctx, `SELECT g.generation FROM lake.segment_generations g WHERE g.tenant=$1 AND g.segment=$2 AND g.generation<>$3 AND NOT EXISTS (SELECT 1 FROM lake.segment_leases l WHERE l.tenant=g.tenant AND l.segment=g.segment AND l.generation=g.generation) ORDER BY g.generation LIMIT 1`, s.tenant, part, active).Scan(&gen)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	for _, table := range []string{"segment_members", "segment_raw", "segment_hot_members", "segment_hot_raw", "segment_generations"} {
		if _, err = tx.ExecContext(ctx, "DELETE FROM lake."+table+" WHERE tenant=? AND segment=? AND generation=?", s.tenant, part, gen); err != nil {
			return err
		}
	}
	return nil
}

func (s segmentStore) rebase(ctx context.Context, tx *sql.Tx, part int, m segmentState, stop string) (segmentState, error) {
	if err := s.collect(ctx, tx, part, m.Generation); err != nil {
		return m, err
	}
	var retained int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.segment_generations WHERE tenant=? AND segment=?", s.tenant, part).Scan(&retained); err != nil {
		return m, err
	}
	if retained >= segmentGenerations {
		return m, fmt.Errorf("retained generation budget: active reader views must be released")
	}
	// The coverage-bound profile caps base rows and hot versions, each at
	// most 4096 raw bytes. Admission has no full-dataset fallback.
	stage := func() error {
		// One cold segment plus the bounded shared hot buffer. Other segments'
		// hot rows can share physical input files, but cannot enter this stage.
		_, err := tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE segment_stage AS SELECT * EXCLUDE(rank) FROM (
 SELECT *,row_number() OVER (PARTITION BY id ORDER BY revision DESC) AS rank FROM `+segmentRawRelation+`
 WHERE tenant=$1 AND segment=$2 AND generation=$3 AND revision<=$4
 ) WHERE rank=1 AND NOT deleted`, s.tenant, part, m.Generation, m.Head)
		return err
	}
	var err error
	if s.trace != nil {
		err = s.trace(part, m, tx, stage)
	} else {
		err = stage()
	}
	if err != nil {
		return m, err
	}
	var rows, bytes int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(sum(octet_length(encode(data))),0) FROM segment_stage").Scan(&rows, &bytes); err != nil {
		return m, err
	}
	limit, _ := s.limits()
	if rows > limit || bytes > limit*segmentImageBytes {
		return m, authority.ErrInvalid
	}
	newGen := m.Generation + 1
	_, err = tx.ExecContext(ctx, `INSERT INTO lake.segment_raw SELECT tenant,segment,?,true,revision,id,deleted,data,doc FROM segment_stage`, newGen)
	if err != nil {
		return m, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake.segment_members SELECT DISTINCT tenant,segment,$1,revision,id,u.item.label,u.item.state,doc.account,doc.owner,true,$1::VARCHAR||'/'||segment::VARCHAR FROM segment_stage,UNNEST(doc.items) AS u(item)`, newGen)
	if err != nil {
		return m, err
	}
	// Exact bag comparisons validate raw + typed payloads and deduplicated
	// memberships before exposing the replacement generation.
	for _, q := range []string{
		`SELECT count(*) FROM ((SELECT id,revision,deleted,data,doc FROM segment_stage EXCEPT ALL SELECT id,revision,deleted,data,doc FROM lake.segment_raw WHERE tenant=$1 AND segment=$2 AND generation=$3) UNION ALL (SELECT id,revision,deleted,data,doc FROM lake.segment_raw WHERE tenant=$1 AND segment=$2 AND generation=$3 EXCEPT ALL SELECT id,revision,deleted,data,doc FROM segment_stage))`,
		`WITH expected AS (SELECT DISTINCT revision,id,u.item.label AS label,u.item.state AS state,doc.account AS account,doc.owner AS owner,$3::VARCHAR||'/'||$2::VARCHAR AS generation_key FROM segment_stage,UNNEST(doc.items) AS u(item)),actual AS (SELECT revision,id,label,state,account,owner,generation_key FROM lake.segment_members WHERE tenant=$1 AND segment=$2 AND generation=$3) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`,
	} {
		var differences int64
		if err = tx.QueryRowContext(ctx, q, s.tenant, part, newGen).Scan(&differences); err != nil {
			return m, err
		}
		if differences != 0 {
			return m, authority.ErrInvariant
		}
	}
	if stop == "after_stage" {
		return m, errLocatedCrash
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.segment_generations VALUES (?,?,?,?,?,?)", s.tenant, part, newGen, m.Head, m.Head, s.fingerprint()); err != nil {
		return m, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.segment_manifest SET generation=?,base_rows=?,hot_rows=0 WHERE tenant=? AND segment=?", newGen, rows, s.tenant, part); err != nil {
		return m, err
	}
	m.Generation = newGen
	m.BaseRows = rows
	m.HotRows = 0
	return m, nil
}

func (s segmentStore) put(ctx context.Context, request string, r segmentRecord, stop string) (int64, error) {
	defer s.enter()()
	if request == "" || len(request) > 256 || r.ID == "" || len(r.ID) > 256 || len(r.Data) > segmentImageBytes || !json.Valid(r.Data) {
		return 0, authority.ErrInvalid
	}
	if stop != "" && stop != "after_stage" && stop != "before_commit" && stop != "after_commit" {
		return 0, authority.ErrInvalid
	}
	body, _ := json.Marshal(r)
	digest := records.Hash(body)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var n int
	var oldDigest string
	var revision int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(digest),''),coalesce(max(revision),0) FROM lake.segment_receipts WHERE tenant=? AND request=?", s.tenant, request).Scan(&n, &oldDigest, &revision); err != nil {
		return 0, err
	}
	if n > 0 {
		if n != 1 || digest != oldDigest {
			return 0, authority.ErrInvariant
		}
		return revision, nil
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.segment_receipts WHERE tenant=?", s.tenant).Scan(&n); err != nil {
		return 0, err
	}
	if n >= segmentReceipts {
		return 0, authority.ErrInvalid
	}
	part := s.partFor(r.ID)
	m, err := s.state(ctx, tx, part)
	if err != nil {
		return 0, err
	}
	if m.Head == int64(^uint64(0)>>1) || m.Generation == int64(^uint64(0)>>1) {
		return 0, authority.ErrInvalid
	}
	_, hotLimit := s.limits()
	if m.HotRows >= hotLimit {
		m, err = s.rebase(ctx, tx, part, m, stop)
		if err != nil {
			return 0, err
		}
	}
	if err = s.insert(ctx, tx, part, m.Generation, m.Head+1, false, r); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.segment_manifest SET head=head+1,hot_rows=hot_rows+1 WHERE tenant=? AND segment=?", s.tenant, part); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.segment_receipts VALUES (?,?,?,?)", s.tenant, request, digest, m.Head+1); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.segment_generations SET head=? WHERE tenant=? AND segment=? AND generation=?", m.Head+1, s.tenant, part, m.Generation); err != nil {
		return 0, err
	}
	if stop == "before_commit" {
		return 0, errLocatedCrash
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	if stop == "after_commit" {
		return 0, errLocatedCrash
	}
	return m.Head + 1, nil
}

func (s segmentStore) pin(ctx context.Context, lease string) error {
	defer s.enter()()
	if lease == "" || len(lease) > 256 {
		return authority.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var leases, duplicates int
	if err = tx.QueryRowContext(ctx, "SELECT count(DISTINCT lease),count(*) FILTER (WHERE lease=?) FROM lake.segment_leases WHERE tenant=?", lease, s.tenant).Scan(&leases, &duplicates); err != nil {
		return err
	}
	if leases >= 8 || duplicates != 0 {
		return authority.ErrInvalid
	}
	var manifests int
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.segment_manifest WHERE tenant=?", s.tenant).Scan(&manifests); err != nil {
		return err
	}
	if manifests != s.partCount() {
		return authority.ErrInvariant
	}
	for part := 0; part < s.partCount(); part++ {
		if _, err = s.state(ctx, tx, part); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.segment_leases SELECT tenant,?,segment,generation,head FROM lake.segment_manifest WHERE tenant=?", lease, s.tenant); err != nil {
		return err
	}
	return tx.Commit()
}

func (s segmentStore) release(ctx context.Context, lease string) error {
	defer s.enter()()
	_, err := s.db.ExecContext(ctx, "DELETE FROM lake.segment_leases WHERE tenant=? AND lease=?", s.tenant, lease)
	return err
}

func (s segmentStore) view(ctx context.Context, lease string) (map[string]string, error) {
	defer s.enter()()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	out := map[string]string{}
	bundle, err := s.leased(ctx, tx, lease)
	if err != nil {
		return nil, err
	}
	for part, m := range bundle {
		rows, err := tx.QueryContext(ctx, segmentCurrent()+"SELECT id,data FROM current_records", s.tenant, part, m.Generation, m.Head)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, data string
			if err = rows.Scan(&id, &data); err != nil {
				rows.Close()
				return nil, err
			}
			if _, ok := out[id]; ok {
				rows.Close()
				return nil, authority.ErrInvariant
			}
			out[id] = data
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
