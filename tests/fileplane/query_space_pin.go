package fileplane

// Bind ownership only after all local snapshots have been acquired. This is a
// short metadata transaction: no object IO or engine work under these locks.
import (
	"context"
	"encoding/json"
)

const querySpacePinSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_query_space_pins (
 reader TEXT PRIMARY KEY, space TEXT NOT NULL REFERENCES qualification.file_query_spaces,
 tenant TEXT NOT NULL, ownership TEXT NOT NULL,
 domains JSONB NOT NULL CHECK(jsonb_typeof(domains)='array' AND jsonb_array_length(domains) BETWEEN 1 AND 64)
);
CREATE TABLE IF NOT EXISTS qualification.file_query_space_sources (
 reader TEXT NOT NULL REFERENCES qualification.file_query_space_pins ON DELETE CASCADE,
 namespace TEXT NOT NULL, raw_snapshot BIGINT NOT NULL, items_snapshot BIGINT NOT NULL,
 route_version BIGINT NOT NULL, PRIMARY KEY(reader,namespace),
 FOREIGN KEY(namespace,reader) REFERENCES qualification.file_reader_pins ON DELETE CASCADE
);`

// Every placement activation must take domain locks in namespace order, then
// update/lock the space row. An ownership change during local preparation is a
// retry, never a source vector assembled from two different ownership maps.
func (p *Plane) bindQuerySpacePin(ctx context.Context, a *PreparedQuerySpace) error {
	if !validQuerySpaceParts(a) {
		return ErrRelational
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var namespaces []string
	var raw, items, routes []int64
	for _, part := range a.parts {
		namespaces = append(namespaces, part.namespace)
		raw = append(raw, part.pair.RawSnapshot)
		items = append(items, part.pair.ItemsSnapshot)
		routes = append(routes, part.pair.RouteVersion)
	}
	// One bounded lock batch, shared between readers. Do not serialize all
	// federated readers behind an exclusive, all-domain publication lock.
	rows, err := tx.QueryContext(ctx, `SELECT namespace FROM qualification.file_domains WHERE namespace=ANY($1::text[]) ORDER BY namespace COLLATE "C" FOR SHARE`, namespaces)
	if err != nil {
		return err
	}
	locked := 0
	for rows.Next() {
		locked++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if locked != len(a.parts) {
		return ErrRelational
	}
	var ownership string
	if err = tx.QueryRowContext(ctx, `SELECT ownership FROM qualification.file_query_spaces WHERE space=$1 AND tenant=$2 FOR SHARE`, a.space, a.tenant).Scan(&ownership); err != nil {
		return err
	}
	ds, digest, err := readQueryDomains(ctx, tx, a.space, a.tenant)
	if err != nil {
		return err
	}
	if ownership != a.ownership || digest != ownership || mustQueryDomains(ds) != mustQueryDomains(a.domains) {
		return ErrRelational
	}
	encoded, err := json.Marshal(ds)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_space_pins VALUES($1,$2,$3,$4,$5)`, a.reader, a.space, a.tenant, ownership, encoded); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_query_space_sources SELECT p.reader,p.namespace,p.raw_snapshot,p.items_snapshot,p.route_version FROM unnest($2::text[],$3::bigint[],$4::bigint[],$5::bigint[]) b(namespace,raw_snapshot,items_snapshot,route_version) JOIN qualification.file_reader_pins p USING(namespace,raw_snapshot,items_snapshot,route_version) WHERE p.reader=$1`, a.reader, namespaces, raw, items, routes)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(len(a.parts)) {
		return ErrRelational
	}
	return tx.Commit()
}

func validQuerySpaceParts(a *PreparedQuerySpace) bool {
	if a == nil || a.reader == "" || len(a.parts) != len(a.domains) {
		return false
	}
	ds, err := validateQueryDomains(a.domains)
	if err != nil || mustQueryDomains(ds) != mustQueryDomains(a.domains) || catalogHash(mustQueryDomains(ds)) != a.ownership {
		return false
	}
	for i, part := range a.parts {
		if part == nil || part.namespace != ds[i].Namespace || part.reader != a.reader || part.tenant != a.tenant {
			return false
		}
	}
	return true
}

// Do not consult current placement here. The durable binding is the ownership
// epoch for this query, including the exact vector of retained local pins.
func (p *Plane) verifyQuerySpacePin(ctx context.Context, a *PreparedQuerySpace) error {
	if !validQuerySpaceParts(a) {
		return ErrRelational
	}
	rows, err := p.DB.QueryContext(ctx, `SELECT p.domains,s.namespace,s.raw_snapshot,s.items_snapshot,s.route_version FROM qualification.file_query_space_pins p JOIN qualification.file_query_space_sources s USING(reader) WHERE p.reader=$1 AND p.space=$2 AND p.tenant=$3 AND p.ownership=$4 ORDER BY s.namespace LIMIT 65`, a.reader, a.space, a.tenant, a.ownership)
	if err != nil {
		return err
	}
	defer rows.Close()
	byNamespace := make(map[string]*PreparedCollectionQuery, len(a.parts))
	for _, part := range a.parts {
		byNamespace[part.namespace] = part
	}
	count := 0
	for rows.Next() {
		var encoded []byte
		var ns string
		var raw, items, routes int64
		if err = rows.Scan(&encoded, &ns, &raw, &items, &routes); err != nil {
			return err
		}
		var ds []QueryDomain
		if json.Unmarshal(encoded, &ds) != nil || mustQueryDomains(ds) != mustQueryDomains(a.domains) {
			return ErrRelational
		}
		part := byNamespace[ns]
		if part == nil || part.pair.RawSnapshot != raw || part.pair.ItemsSnapshot != items || part.pair.RouteVersion != routes {
			return ErrRelational
		}
		delete(byNamespace, ns)
		count++
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if count != len(a.parts) || len(byNamespace) != 0 {
		return ErrRelational
	}
	return nil
}
