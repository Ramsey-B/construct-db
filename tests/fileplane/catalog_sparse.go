package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"jsonstorage/internal/jsonprofile"
)

type catalogSplitChild struct {
	Prefix, Slice, Status     string
	Generation                int64
	Active, Private, Complete bool
	Collections               map[string]bool
}
type catalogSplitWork struct {
	Namespace, Tenant, TenantKey, Prefix, After, Last string
	RouteVersion                                      int64
	Scopes                                            []jsonprofile.Collection
	Children                                          []catalogSplitChild
	Targets                                           []catalogTarget
	Skipped                                           int
}

// Preparation reads at most eight memberships and sixteen immediate profile
// headers. Pending active profiles defer this page; other catalog work may run.
// Terminal refusals/retired children remain unknown, never proven empty. Public
// profile decoding occurs after ending the read transaction and without the
// publication lock. At most sixteen 1-MiB public summaries can be read per page.
func (p *Plane) catalogSplitPrepare(ctx context.Context, ns string) (*catalogSplitWork, error) {
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	w := &catalogSplitWork{Namespace: ns}
	err = tx.QueryRowContext(ctx, `SELECT s.tenant,s.tenant_key,s.prefix,s.after_key,r.version FROM qualification.file_catalog_splits s JOIN qualification.file_routing_domains r USING(namespace) WHERE s.namespace=$1 ORDER BY s.queued_at,s.tenant_key,s.prefix LIMIT 1`, ns).Scan(&w.Tenant, &w.TenantKey, &w.Prefix, &w.After, &w.RouteVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT n.collection_key,c.collection FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key) WHERE n.namespace=$1 AND n.prefix=$2 AND n.collection_key>$3 AND n.tenant_key=$4 AND c.tenant=$5 ORDER BY n.collection_key LIMIT 8`, ns, w.Prefix, w.After, w.TenantKey, w.Tenant)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var collection string
		if err = rows.Scan(&w.Last, &collection); err != nil {
			break
		}
		w.Scopes = append(w.Scopes, jsonprofile.Collection{TenantID: w.Tenant, CollectionID: collection})
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(w.Scopes) == 0 {
		return w, tx.Commit()
	}
	var prefixes []string
	for _, digit := range "0123456789abcdef" {
		prefixes = append(prefixes, w.Prefix+string(digit))
	}
	rows, err = tx.QueryContext(ctx, `SELECT r.prefix,r.slice,r.retired IS NULL,coalesce(j.generation,0),coalesce(j.status,'absent'),j.merge_state IS NOT NULL FROM unnest($3::text[]) p(prefix) JOIN qualification.file_routes r ON r.namespace=$1 AND r.tenant=$2 AND r.prefix=p.prefix LEFT JOIN qualification.file_profile_jobs j ON j.namespace=r.namespace AND j.slice=r.slice ORDER BY r.prefix`, ns, w.Tenant, prefixes)
	if err != nil {
		return nil, err
	}
	waiting := false
	var slices []string
	for rows.Next() {
		var c catalogSplitChild
		if err = rows.Scan(&c.Prefix, &c.Slice, &c.Active, &c.Generation, &c.Status, &c.Private); err != nil {
			break
		}
		w.Children = append(w.Children, c)
		slices = append(slices, c.Slice)
		waiting = waiting || (c.Active && (c.Status == "pending" || c.Status == "absent"))
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(w.Children) != 16 {
		return nil, errors.New("catalog split topology")
	}
	if waiting {
		return nil, nil
	}
	rows, err = tx.QueryContext(ctx, `SELECT slice,CASE WHEN octet_length(summary::text)<=1048576 THEN summary ELSE NULL END FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=ANY($2::text[]) AND status='ready'`, ns, slices)
	if err != nil {
		return nil, err
	}
	data := map[string][]byte{}
	for rows.Next() {
		var slice string
		var b []byte
		if err = rows.Scan(&slice, &b); err != nil {
			break
		}
		data[slice] = b
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	for i := range w.Children {
		c := &w.Children[i]
		if !c.Active || c.Status != "ready" || !c.Private {
			continue
		}
		b := data[c.Slice]
		if len(b) == 0 || len(b) > 1<<20 {
			return nil, jsonprofile.ErrEvidence
		}
		var s SliceProfile
		if err = json.Unmarshal(b, &s); err != nil {
			return nil, err
		}
		if s.Version == "slice-profile-paged-v1" && s.CollectionPages != "" && s.Slice == c.Slice && s.Generation == c.Generation && s.RouteVersion <= w.RouteVersion {
			// A paged header is not an empty membership list. Conservatively
			// retain these bounded children; collection-scoped catalog reads
			// subsequently establish presence/absence from their page proofs.
			continue
		}
		if s.Version != "slice-profile-v1" || s.Slice != c.Slice || s.Generation != c.Generation || s.RouteVersion > w.RouteVersion || len(s.Collections) > 32 {
			return nil, jsonprofile.ErrEvidence
		}
		c.Collections = map[string]bool{}
		for _, profile := range s.Collections {
			if profile.Source.TenantID != w.Tenant || profile.Source.Slice != c.Slice || profile.Source.Snapshot != fmt.Sprintf("%s@%d", ns, s.RawSnapshot) || c.Collections[profile.Source.CollectionID] || (s.Complete && !profile.Complete) {
				return nil, jsonprofile.ErrEvidence
			}
			c.Collections[profile.Source.CollectionID] = true
		}
		c.Complete = s.Complete
	}
	for _, scope := range w.Scopes {
		// Always replace the parent: it used to be a leaf, including the case
		// where every child now proves this collection empty.
		w.Targets = append(w.Targets, catalogTarget{scope, w.Prefix})
		for _, c := range w.Children {
			if c.Complete && !c.Collections[scope.CollectionID] {
				w.Skipped++
				continue
			}
			w.Targets = append(w.Targets, catalogTarget{scope, c.Prefix})
		}
	}
	return w, nil
}

func (p *Plane) catalogSplitFinish(ctx context.Context, w *catalogSplitWork) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch, version int64
	if err = tx.QueryRowContext(ctx, `SELECT d.epoch,r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE namespace=$1 FOR UPDATE OF d`, w.Namespace).Scan(&epoch, &version); err != nil {
		return err
	}
	if version != w.RouteVersion {
		return ErrCatalogStale
	}
	var after, tenant string
	err = tx.QueryRowContext(ctx, `SELECT after_key,tenant FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2 AND prefix=$3`, w.Namespace, w.TenantKey, w.Prefix).Scan(&after, &tenant)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrCatalogStale
	}
	if err != nil {
		return err
	}
	if after != w.After || tenant != w.Tenant {
		return ErrCatalogStale
	}
	if len(w.Children) > 0 {
		var slices []string
		for _, c := range w.Children {
			slices = append(slices, c.Slice)
		}
		rows, e := tx.QueryContext(ctx, `SELECT s.slice,coalesce(j.generation,0),coalesce(j.status,'absent') FROM unnest($2::text[]) s(slice) LEFT JOIN qualification.file_profile_jobs j ON j.namespace=$1 AND j.slice=s.slice`, w.Namespace, slices)
		if e != nil {
			return e
		}
		expected := map[string]catalogSplitChild{}
		for _, c := range w.Children {
			expected[c.Slice] = c
		}
		seen := 0
		for rows.Next() {
			var slice, status string
			var gen int64
			if err = rows.Scan(&slice, &gen, &status); err != nil {
				break
			}
			c, ok := expected[slice]
			if !ok || c.Generation != gen || c.Status != status {
				err = ErrCatalogStale
				break
			}
			seen++
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return err
		}
		if seen != 16 {
			return ErrCatalogStale
		}
	}
	if err = invalidateCatalog(ctx, tx, w.Namespace, w.Targets); err != nil {
		return err
	}
	if len(w.Scopes) < 8 {
		_, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2 AND prefix=$3`, w.Namespace, w.TenantKey, w.Prefix)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE qualification.file_catalog_splits SET after_key=$4 WHERE namespace=$1 AND tenant_key=$2 AND prefix=$3`, w.Namespace, w.TenantKey, w.Prefix, w.Last)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Plane) catalogSplitStep(ctx context.Context, ns string) (bool, error) {
	w, err := p.catalogSplitPrepare(ctx, ns)
	if err != nil || w == nil {
		return false, err
	}
	err = p.catalogSplitFinish(ctx, w)
	if errors.Is(err, ErrCatalogStale) {
		return true, nil
	}
	return true, err
}

func catalogEmpty(e *jsonprofile.Evidence) bool {
	if e == nil {
		return false
	}
	s := e.Summary()
	return s.Complete && s.RecordsSeen == 0 && s.RecordsProfiled == 0 && len(s.Fields) == 0
}

// Domain lock is held. Never delete a root or disconnect an existing child.
// Deletion is a semantic no-op for ancestors: a proven-empty child and a missing
// sparse child both denote zero live records. Writes recreate every ancestor.
func deleteEmptyCatalogNode(ctx context.Context, tx *sql.Tx, a *catalogAttempt) error {
	if a.Prefix == "" {
		return errors.New("cannot prune catalog root")
	}
	var children []string
	for _, digit := range "0123456789abcdef" {
		children = append(children, a.Prefix+string(digit))
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_catalog_nodes n WHERE n.namespace=$1 AND n.collection_key=$2 AND n.prefix=$3 AND n.generation=$4 AND n.incarnation=$5::uuid AND n.status='ready' AND NOT EXISTS(SELECT 1 FROM qualification.file_catalog_nodes c WHERE c.namespace=$1 AND c.collection_key=$2 AND c.prefix=ANY($6::text[]))`, a.Namespace, a.Key, a.Prefix, a.Generation, a.Incarnation, children)
	return err
}

// Upgrade existing ready/empty rows lazily through a partial index, deepest first.
// Work and decoding are bounded to one node and sixteen child addresses per step.
func (p *Plane) catalogPruneStep(ctx context.Context, ns string) (bool, error) {
	a := &catalogAttempt{Namespace: ns}
	var data []byte
	err := p.DB.QueryRowContext(ctx, `SELECT collection_key,prefix,generation,incarnation::text,merge_state FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='ready' AND prefix<>'' AND summary->>'coverage_complete'='true' AND summary->>'records_seen'='0' AND summary->>'records_profiled'='0' ORDER BY length(prefix) DESC,collection_key,prefix LIMIT 1`, ns).Scan(&a.Key, &a.Prefix, &a.Generation, &a.Incarnation, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	e, err := jsonprofile.DecodeEvidence(data)
	if err != nil {
		return false, err
	}
	if !catalogEmpty(e) || e.Partition() != a.Prefix || catalogHash(e.Summary().Source.TenantID, e.Summary().Source.CollectionID) != a.Key {
		return false, jsonprofile.ErrEvidence
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return false, err
	}
	if err = deleteEmptyCatalogNode(ctx, tx, a); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
