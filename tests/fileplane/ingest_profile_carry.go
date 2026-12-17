package fileplane

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"jsonstorage/internal/jsonprofile"
)

// Only the controller's fixed SELECT * from its pinned source can use this
// transfer. It is not an API for asserting equivalence of arbitrary snapshots.
// Candidate lineage, statement identity and owner/token are checked by adoption;
// this payload is installed in that same transaction or not installed at all.
type profileRewriteCarry struct {
	generation int64
	oldPublic  string
	summary    *SliceProfile
	unitKey    string
	unit       []byte
}

func (p *Plane) prepareProfileRewriteCarry(ctx context.Context, r migrationRebuild) (*profileRewriteCarry, error) {
	if r.Split != nil {
		return nil, errors.New("cannot carry whole-slice evidence through a split")
	}
	var status, tenant, prefix string
	var public, private []byte
	var generation, version int64
	err := p.DB.QueryRowContext(ctx, `SELECT j.status,j.generation,j.summary,j.merge_state,j.tenant,r.prefix,d.version FROM qualification.file_profile_jobs j JOIN qualification.file_routes r USING(namespace,slice) JOIN qualification.file_routing_domains d USING(namespace) WHERE j.namespace=$1 AND j.slice=$2 AND r.retired IS NULL`, r.Plan.Namespace, r.Plan.Slice).Scan(&status, &generation, &public, &private, &tenant, &prefix, &version)
	if err != nil {
		return nil, err
	}
	if status != "ready" || len(public) > 1<<20 {
		return nil, nil
	}
	var old SliceProfile
	if json.Unmarshal(public, &old) != nil || !old.Complete || old.Generation != generation || old.Slice != r.Plan.Slice {
		return nil, nil
	}
	states, err := decodeSliceEvidence(&old, private)
	if err != nil {
		return nil, nil // never preserve corrupt/incomplete evidence
	}
	base := map[string]string{}
	var rawSnapshot, itemsSnapshot int64
	for _, stage := range []string{"raw", "items"} {
		var location string
		var snapshot int64
		if err = p.DB.QueryRowContext(ctx, `SELECT candidate,snapshot FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3 AND epoch=$4 AND terminal`, r.Plan.Namespace, r.Plan.Operation, stage, r.Epoch).Scan(&location, &snapshot); err != nil {
			return nil, err
		}
		base[stage] = location
		if stage == "raw" {
			rawSnapshot = snapshot
		} else {
			itemsSnapshot = snapshot
		}
	}
	a := &profileAttempt{Namespace: r.Plan.Namespace, Slice: r.Plan.Slice, Tenant: tenant, Prefix: prefix, Generation: generation + 1, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawLocation: base["raw"], ItemsLocation: base["items"], RawSnapshot: rawSnapshot, ItemsSnapshot: itemsSnapshot}, RouteVersion: version}}
	profiles := map[string]*jsonprofile.Evidence{}
	var rows int64
	for _, state := range states {
		s := state.Summary()
		if !state.IsLeaf() || !s.Complete || state.Partition() != prefix || s.Source.TenantID != tenant || s.Source.Slice != a.Slice || s.Limits != profileLimits() {
			return nil, nil
		}
		source := s.Source
		source.Snapshot = fmt.Sprintf("%s@%d", a.Namespace, rawSnapshot)
		e, err := jsonprofile.MergeLeafSources(source, prefix, []*jsonprofile.Evidence{state})
		if err != nil {
			return nil, err
		}
		profiles[source.CollectionID] = e
		rows += s.RecordsSeen
	}
	carry := &profileRewriteCarry{generation: generation, oldPublic: string(public)}
	carry.summary, err = profileEvidenceSummary(a, profiles)
	if err != nil {
		return nil, err
	}
	inv, err := p.PartitionInventory(ctx, MaintenancePlan{r.Plan.Namespace, r.Plan.Operation, r.Plan.Slice, base}, "raw")
	if err != nil {
		return nil, err
	}
	_, tasks, err := p.profileUnitPlan(ctx, a, inv)
	if err != nil {
		return nil, err
	}
	// A whole-source proof cannot be divided among multiple output files. Carry
	// the slice summary in that case, but do not invent per-file contributions.
	if len(tasks) == 1 && len(tasks[0].EqualityDeleteFiles) == 0 && tasks[0].File.Count() == rows {
		carry.unitKey = profileUnitKey(a, tasks[0])
		wire := []json.RawMessage{}
		for _, s := range carry.summary.Collections {
			source := s.Source
			source.Snapshot = "unit:" + carry.unitKey
			e, err := jsonprofile.MergeLeafSources(source, prefix, []*jsonprofile.Evidence{profiles[source.CollectionID]})
			if err != nil {
				return nil, err
			}
			b, err := e.EncodePrivate()
			if err != nil {
				return nil, err
			}
			wire = append(wire, b)
		}
		payload, err := json.Marshal(wire)
		if err != nil {
			return nil, err
		}
		carry.unit, err = json.Marshal(profileProgressEnvelope{Payload: payload, Digest: fmt.Sprintf("%x", sha256.Sum256(payload))})
		if err != nil || len(carry.unit) > maxSliceEvidenceBytes {
			return nil, jsonprofile.ErrEvidence
		}
		if _, err = decodeProfileUnit(a, carry.unitKey, carry.unit); err != nil {
			return nil, err
		}
	}
	return carry, nil
}

func (c *profileRewriteCarry) publish(ctx context.Context, tx *sql.Tx, m MaintenancePlan) error {
	public, err := json.Marshal(c.summary)
	if err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET generation=generation+1,summary=$4,merge_state=$5,reason='' WHERE namespace=$1 AND slice=$2 AND generation=$3 AND status='ready' AND summary=$6::jsonb`, m.Namespace, m.Tenant, c.generation, public, c.summary.mergeState, c.oldPublic)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_units WHERE namespace=$1 AND slice=$2`, m.Namespace, m.Tenant); err != nil {
		return err
	}
	units := 0
	if c.unitKey != "" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_units(namespace,slice,unit_key,evidence) VALUES($1,$2,$3,$4)`, m.Namespace, m.Tenant, c.unitKey, c.unit); err != nil {
			return err
		}
		units = 1
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_ingest_maintenance_domains SET profiles_preserved=profiles_preserved+1,units_preserved=units_preserved+$2 WHERE namespace=$1`, m.Namespace, units); err != nil {
		return err
	}
	// Recheck headroom after packing; a rewrite is not proof it became smaller.
	return enqueueIngestMaintenance(ctx, tx, m.Namespace, []string{m.Tenant})
}

func (p *Plane) ingestSplitOutputBudget(ctx context.Context, s SplitPlan) error {
	base := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		var location string
		if err := p.DB.QueryRowContext(ctx, `SELECT candidate FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3 AND terminal`, s.Namespace, s.Operation, stage).Scan(&location); err != nil {
			return err
		}
		base[stage] = location
	}
	for _, digit := range "0123456789abcdef" {
		m := MaintenancePlan{s.Namespace, s.Operation, routeSlice(s.Tenant, s.Prefix+string(digit)), base}
		for _, stage := range []string{"raw", "items"} {
			if _, err := p.PartitionInventory(ctx, m, stage); err != nil {
				return err
			}
		}
	}
	return nil
}
