package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Qualification of a physical access boundary, not a production write API.
// Hashes route records; full tenant/id equality still determines identity.
func routeHash(tenant, id string) [32]byte {
	h := sha256.New()
	var size [8]byte
	for _, s := range []string{tenant, id} {
		binary.BigEndian.PutUint64(size[:], uint64(len(s)))
		h.Write(size[:])
		h.Write([]byte(s))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func routeMatches(prefix string, key [32]byte) bool {
	if len(prefix) > 256 {
		return false
	}
	for i, b := range []byte(prefix) {
		if b != '0' && b != '1' {
			return false
		}
		if (key[i/8]>>uint(7-i%8))&1 != b-'0' {
			return false
		}
	}
	return true
}

func routeBounds(prefix string) (string, string, error) {
	if len(prefix) > 256 || strings.Trim(prefix, "01") != "" {
		return "", "", errors.New("invalid route prefix")
	}
	lo := new(big.Int)
	if prefix != "" {
		lo.SetString(prefix, 2)
	}
	lo.Lsh(lo, uint(256-len(prefix)))
	hi := new(big.Int).Add(lo, new(big.Int).Lsh(big.NewInt(1), uint(256-len(prefix))))
	upper := fmt.Sprintf("%064x", hi)
	if hi.BitLen() > 256 {
		upper = "g"
	}
	return fmt.Sprintf("%064x", lo), upper, nil
}

func routePredicate(prefix string) (string, error) {
	lo, hi, err := routeBounds(prefix)
	if err != nil {
		return "", err
	}
	// Byte lengths and big-endian framing match Go even for Unicode/delimiters.
	h := `lower(to_hex(sha256(concat(to_big_endian_64(length(to_utf8(tenant))),to_utf8(tenant),to_big_endian_64(length(to_utf8(id))),to_utf8(id)))))`
	return h + ">=" + quote(lo) + " AND " + h + "<" + quote(hi), nil
}

type shardView struct {
	Schema     string       `json:"schema"`
	Raw        int64        `json:"raw"`
	Items      int64        `json:"items"`
	SourceRaw  int64        `json:"source_raw"`
	Definition string       `json:"definition"`
	Parents    int64        `json:"parents"`
	Elements   int64        `json:"elements"`
	RawFiles   FileEvidence `json:"raw_files"`
	ItemFiles  FileEvidence `json:"items_files"`
}

var errShardBudget = errors.New("physical shard requires split or maintenance")

func (v shardView) admissible() error {
	if !receiptDomain.MatchString(v.Schema) || v.Raw <= 0 || v.Items <= 0 || v.SourceRaw != v.Raw || v.Definition != receiptProjectionVersion || v.Parents < 0 || v.Elements < 0 {
		return errors.New("incomplete or mismatched shard view")
	}
	if v.Parents > 2048 || v.Elements > 4096 {
		return errShardBudget
	}
	for _, f := range []FileEvidence{v.RawFiles, v.ItemFiles} {
		if f.DataFiles < 1 || f.DeleteFiles < 0 || f.Bytes < 0 || f.Manifests < 1 || f.Snapshots < 1 {
			return errors.New("missing physical shard evidence")
		}
		if f.DataFiles+f.DeleteFiles > 32 || f.Bytes > 8<<20 || f.Manifests > 32 || f.Snapshots > 32 {
			return errShardBudget
		}
	}
	return nil
}

type routeNode struct {
	ID           int64
	Base         int64 // candidate's immutable source node; never a routing identity
	Prefix, Kind string
	Left, Right  int64
	View         *shardView
}
type routeHead struct {
	Root, Epoch int64
	Busy        string
}
type routeDirectory struct {
	db     *sql.DB
	domain string
}

func newRouteDirectory(ctx context.Context, db *sql.DB, domain string) (*routeDirectory, error) {
	_, err := db.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS qualification;
 CREATE TABLE IF NOT EXISTS qualification.route_nodes (
 domain TEXT NOT NULL,id BIGSERIAL,prefix TEXT NOT NULL,kind TEXT NOT NULL CHECK(kind IN ('leaf','branch','empty')),
 left_id BIGINT NOT NULL DEFAULT 0,right_id BIGINT NOT NULL DEFAULT 0,descriptor JSONB,
 PRIMARY KEY(domain,id));
 CREATE TABLE IF NOT EXISTS qualification.route_heads(domain TEXT PRIMARY KEY,root BIGINT NOT NULL,epoch BIGINT NOT NULL,busy TEXT NOT NULL DEFAULT '');
 CREATE TABLE IF NOT EXISTS qualification.route_jobs(domain TEXT NOT NULL,token TEXT NOT NULL,base_root BIGINT NOT NULL,base_epoch BIGINT NOT NULL,intent JSONB NOT NULL,state TEXT NOT NULL,PRIMARY KEY(domain,token));
 CREATE TABLE IF NOT EXISTS qualification.route_history(domain TEXT NOT NULL,epoch BIGINT NOT NULL,root BIGINT NOT NULL,PRIMARY KEY(domain,epoch));`)
	return &routeDirectory{db, domain}, err
}

type routeSQL interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (d *routeDirectory) node(ctx context.Context, q routeSQL, id int64) (n routeNode, err error) {
	var b []byte
	err = q.QueryRowContext(ctx, `SELECT id,prefix,kind,left_id,right_id,descriptor FROM qualification.route_nodes WHERE domain=$1 AND id=$2`, d.domain, id).Scan(&n.ID, &n.Prefix, &n.Kind, &n.Left, &n.Right, &b)
	if err == nil && n.Kind == "leaf" {
		err = json.Unmarshal(b, &n.View)
	}
	return
}

func (d *routeDirectory) insert(ctx context.Context, q routeSQL, n routeNode) (int64, error) {
	if _, _, err := routeBounds(n.Prefix); err != nil {
		return 0, err
	}
	var b any
	switch n.Kind {
	case "leaf":
		if n.View == nil {
			return 0, errors.New("missing leaf")
		}
		if err := n.View.admissible(); err != nil {
			return 0, err
		}
		raw, _ := json.Marshal(n.View)
		b = raw
	case "empty":
		if n.View != nil || n.Left != 0 || n.Right != 0 {
			return 0, errors.New("invalid empty leaf")
		}
	case "branch":
		if len(n.Prefix) == 256 || n.View != nil {
			return 0, errors.New("invalid branch")
		}
		for bit, id := range []int64{n.Left, n.Right} {
			child, err := d.node(ctx, q, id)
			if err != nil {
				return 0, err
			}
			if child.Prefix != n.Prefix+fmt.Sprint(bit) {
				return 0, errors.New("routing gap/overlap")
			}
		}
	default:
		return 0, errors.New("invalid node kind")
	}
	var id int64
	err := q.QueryRowContext(ctx, `INSERT INTO qualification.route_nodes(domain,prefix,kind,left_id,right_id,descriptor) VALUES ($1,$2,$3,$4,$5,$6) RETURNING id`, d.domain, n.Prefix, n.Kind, n.Left, n.Right, b).Scan(&id)
	return id, err
}

func (d *routeDirectory) bootstrap(ctx context.Context, root int64) error {
	n, err := d.node(ctx, d.db, root)
	if err != nil {
		return err
	}
	if n.Prefix != "" {
		return errors.New("root does not cover key space")
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.route_heads VALUES ($1,$2,1,'')`, d.domain, root); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.route_history VALUES ($1,1,$2)`, d.domain, root); err != nil {
		return err
	}
	return tx.Commit()
}

func (d *routeDirectory) head(ctx context.Context) (h routeHead, err error) {
	err = d.db.QueryRowContext(ctx, `SELECT root,epoch,busy FROM qualification.route_heads WHERE domain=$1`, d.domain).Scan(&h.Root, &h.Epoch, &h.Busy)
	return
}

const routeLookupSQL = `WITH RECURSIVE path AS (
 SELECT n.*,0 AS depth FROM qualification.route_nodes n WHERE domain=$1 AND id=$2
 UNION ALL
 SELECT n.*,p.depth+1 FROM path p JOIN qualification.route_nodes n ON n.domain=$1 AND n.id=
 CASE WHEN (get_byte($3::bytea,length(p.prefix)/8) & (128 >> (length(p.prefix)%8)))=0 THEN p.left_id ELSE p.right_id END
 WHERE p.kind='branch' AND p.depth<256)
 SELECT id,prefix,kind,left_id,right_id,descriptor,depth FROM path ORDER BY depth`

func (d *routeDirectory) locate(ctx context.Context, root int64, key [32]byte) (path []routeNode, err error) {
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Require index-oriented point traversal even while the fixture catalog is
	// tiny. This is local to this transaction, not a server-wide optimizer change.
	if _, err = tx.ExecContext(ctx, `SET LOCAL enable_seqscan=off`); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, routeLookupSQL, d.domain, root, key[:])
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var n routeNode
		var b []byte
		var depth int
		if err = rows.Scan(&n.ID, &n.Prefix, &n.Kind, &n.Left, &n.Right, &b, &depth); err != nil {
			return nil, err
		}
		if depth != len(path) || depth > 256 || !routeMatches(n.Prefix, key) {
			return nil, errors.New("invalid route traversal")
		}
		if n.Kind == "leaf" {
			if err = json.Unmarshal(b, &n.View); err != nil {
				return nil, err
			}
		}
		path = append(path, n)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(path) == 0 || path[len(path)-1].Kind == "branch" {
		return nil, errors.New("incomplete route")
	}
	return path, tx.Commit()
}

func (d *routeDirectory) reserve(ctx context.Context, h routeHead, token string, intent any) error {
	if token == "" {
		return errors.New("empty attempt")
	}
	b, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE qualification.route_heads SET busy=$4 WHERE domain=$1 AND root=$2 AND epoch=$3 AND busy=''`, d.domain, h.Root, h.Epoch, token)
	if err = exactlyOne(res, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.route_jobs VALUES ($1,$2,$3,$4,$5,'prepared')`, d.domain, token, h.Root, h.Epoch, b); err != nil {
		return err
	}
	return tx.Commit()
}

// Replace a pinned subtree through path-copying; untouched references are reused.
// Callers must finish bounded data/coverage validation before inserting leaves.
func (d *routeDirectory) replace(ctx context.Context, q routeSQL, path []routeNode, replacement int64) (int64, error) {
	if len(path) == 0 {
		return 0, errors.New("empty replacement path")
	}
	n, err := d.node(ctx, q, replacement)
	if err != nil {
		return 0, err
	}
	if n.Prefix != path[len(path)-1].Prefix {
		return 0, errors.New("replacement changed key coverage")
	}
	for i := len(path) - 2; i >= 0; i-- {
		parent := path[i]
		if parent.Left == path[i+1].ID {
			parent.Left = replacement
		} else if parent.Right == path[i+1].ID {
			parent.Right = replacement
		} else {
			return 0, errors.New("invalid replacement ancestry")
		}
		replacement, err = d.insert(ctx, q, parent)
		if err != nil {
			return 0, err
		}
	}
	return replacement, nil
}

func (d *routeDirectory) activate(ctx context.Context, h routeHead, token string, root int64) error {
	n, err := d.node(ctx, d.db, root)
	if err != nil {
		return err
	}
	if n.Prefix != "" {
		return errors.New("incomplete candidate root")
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE qualification.route_jobs SET state='published' WHERE domain=$1 AND token=$2 AND base_root=$3 AND base_epoch=$4 AND state='prepared'`, d.domain, token, h.Root, h.Epoch)
	if err = exactlyOne(res, err); err != nil {
		return err
	}
	res, err = tx.ExecContext(ctx, `UPDATE qualification.route_heads SET root=$5,epoch=epoch+1,busy='' WHERE domain=$1 AND root=$2 AND epoch=$3 AND busy=$4`, d.domain, h.Root, h.Epoch, token, root)
	if err = exactlyOne(res, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.route_history VALUES ($1,$2,$3)`, d.domain, h.Epoch+1, root); err != nil {
		return err
	}
	return tx.Commit()
}

// Explain the actual indexed lookup, not an unrelated synthetic SQL plan.
func (d *routeDirectory) explain(ctx context.Context, root int64, key [32]byte) (json.RawMessage, error) {
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SET LOCAL enable_seqscan=off`); err != nil {
		return nil, err
	}
	var b json.RawMessage
	err = tx.QueryRowContext(ctx, `EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) `+routeLookupSQL, d.domain, root, key[:]).Scan(&b)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(string(b), "Index Scan") || strings.Contains(string(b), "Seq Scan") {
		return nil, fmt.Errorf("non-indexed directory lookup for %s", hex.EncodeToString(key[:]))
	}
	return b, tx.Commit()
}
