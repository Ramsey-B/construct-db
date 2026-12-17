package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"

	"jsonstorage/internal/ingest"
)

// RunConnection reads one stored connection and admits it. The secret is
// decrypted for the request and is not part of the result. This is the entry
// the collection host calls; it is not an HTTP route.
func RunConnection(ctx context.Context, db *sql.DB, admission *Admission, masterKey []byte, namespace, tenant, connectionID string, objects ingest.ObjectStore) (ingest.Result, error) {
	directory, err := ingest.NewDirectory(db, namespace)
	if err != nil {
		return ingest.Result{}, err
	}
	conn, err := directory.Connection(ctx, tenant, connectionID)
	if err != nil {
		return ingest.Result{}, err
	}
	secret, err := directory.OpenSecret(ctx, tenant, connectionID, masterKey)
	if err != nil {
		return ingest.Result{}, err
	}
	proxy, err := ingest.NewProxy(conn.BaseURL, secret, conn.AllowPrivate)
	wipeBytes(secret)
	if err != nil {
		return ingest.Result{}, err
	}
	defer proxy.Wipe()
	pauses, err := ingest.NewPauses(db, namespace)
	if err != nil {
		return ingest.Result{}, err
	}
	proxy.SetPace(pauses)
	budgets, err := ingest.NewBudgets(db, namespace)
	if err != nil {
		return ingest.Result{}, err
	}
	proxy.SetBudget(budgets, conn.RateLimit, conn.RateWindow)
	if conn.RateLimit < 1 {
		learned, err := ingest.NewLearned(db, namespace)
		if err != nil {
			return ingest.Result{}, err
		}
		proxy.SetLearner(learned)
	}
	proxy.SetClass("sync")
	config, err := json.Marshal(map[string]any{"base_url": conn.BaseURL, "path": conn.Path, "page_size": conn.PageSize})
	if err != nil {
		return ingest.Result{}, err
	}
	spec := ingest.Spec{IntegrationID: conn.IntegrationID, TenantID: conn.TenantID, CollectionID: conn.CollectionID, IDField: conn.IDField}
	progress, err := ingest.NewProgress(db, namespace, spec)
	if err != nil {
		return ingest.Result{}, err
	}
	var held ingest.Quarantine
	if objects != nil {
		held = progress.Quarantine(objects)
	}
	return ingest.Apply(ctx, ingest.OData{Client: proxy.Client()}, ingest.ReadRequest{
		Config: config, Partition: conn.Path,
	}, spec, IngestRecords(admission), progress.Operations(), progress.Cursor(), held)
}

// RunNext claims one due connection, reads it, and schedules the next run
// after the wait. It is not an HTTP route. A false result means nothing was due.
func RunNext(ctx context.Context, db *sql.DB, admission *Admission, masterKey []byte, namespace string, objects ingest.ObjectStore) (ingest.Result, bool, error) {
	queue, err := ingest.NewQueue(db, namespace)
	if err != nil {
		return ingest.Result{}, false, err
	}
	if err = queue.Init(ctx); err != nil {
		return ingest.Result{}, false, err
	}
	claim, ok, err := queue.Claim(ctx)
	if err != nil || !ok {
		return ingest.Result{}, false, err
	}
	result, err := RunConnection(ingest.WithLease(ctx, claim.LeaseID), db, admission, masterKey, namespace, claim.Tenant, claim.ConnectionID, objects)
	if done := queue.Finish(ctx, claim.LeaseID); done != nil && err == nil {
		err = done
	}
	return result, true, err
}

func wipeBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
