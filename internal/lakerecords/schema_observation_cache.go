package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const schemaObservationEntries = 128
const schemaObservationTTL = 5 * time.Second

type schemaObservationEpoch struct {
	Requested, ActiveBatch, Maintenance int64
	MaintenanceActive, MaintenanceDone  bool
}

type schemaObservationEntry struct {
	epoch schemaObservationEpoch
	id    jsonprofile.Source
	until time.Time
}

// Metadata hints only. Never consulted by Capture, read-after verification,
// execution or retention. Every lookup reads fresh publication counters first;
// TTL also bounds an in-flight native-commit/control-notification gap.
type schemaObservationCache struct {
	mu      sync.Mutex
	entries map[jsonprofile.Collection]schemaObservationEntry
	ring    [schemaObservationEntries]jsonprofile.Collection
	next    int
}

func (c *schemaObservationCache) get(collection jsonprofile.Collection, epoch schemaObservationEpoch) (jsonprofile.Source, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[collection]
	return e.id, ok && e.epoch == epoch && time.Now().Before(e.until)
}

func (c *schemaObservationCache) put(collection jsonprofile.Collection, epoch schemaObservationEpoch, id jsonprofile.Source) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[jsonprofile.Collection]schemaObservationEntry, schemaObservationEntries)
	}
	if _, found := c.entries[collection]; !found {
		if len(c.entries) == schemaObservationEntries {
			delete(c.entries, c.ring[c.next])
		}
		c.ring[c.next] = collection
		c.next = (c.next + 1) % schemaObservationEntries
	}
	c.entries[collection] = schemaObservationEntry{epoch: epoch, id: id, until: time.Now().Add(schemaObservationTTL)}
}

func (r *QueryReader) schemaObservationEpoch(ctx context.Context, c jsonprofile.Collection) (schemaObservationEpoch, bool, error) {
	var e schemaObservationEpoch
	if r.admission == nil || r.admission.control == nil {
		return e, false, nil
	}
	err := r.admission.control.QueryRowContext(ctx, `SELECT w.requested,COALESCE(c.active_batch,0),
COALESCE(m.generation,0),COALESCE(m.active,false),COALESCE(m.complete,false)
FROM lake_admission.collections c JOIN lake_admission.schema_work w USING(namespace,scope)
LEFT JOIN lake_admission.maintenance m USING(namespace,scope)
WHERE c.namespace=$1 AND c.scope=$2 AND c.tenant=$3 AND c.collection=$4`,
		r.admission.namespace, scopeKey(c), c.TenantID, c.CollectionID).Scan(&e.Requested, &e.ActiveBatch, &e.Maintenance, &e.MaintenanceActive, &e.MaintenanceDone)
	if errors.Is(err, sql.ErrNoRows) {
		return e, false, nil // Unenrolled/legacy adapters retain fresh catalog reads.
	}
	return e, err == nil, err
}
