package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
)

// ExpireMetadata is a one-shot metadata-only action in the already pinned
// maintenance executable. It intentionally does not reuse the rewrite protocol.
// Only the persisted job from Admission.ExpireCleanup is an authorized caller.
func (m *MaintenanceCommand) ExpireMetadata(ctx context.Context, j CleanupJob) (TableSnapshot, error) {
	var out TableSnapshot
	s := j.Selection
	if j.State != "expiring" || s.Generation <= 0 || s.Digest != retentionDigest(s, j.Protected) {
		return out, ErrEvidence
	}
	name := j.PhysicalTable
	if name == "" {
		var err error
		name, err = tableName(j.Collection)
		if err != nil {
			return out, err
		}
	} else if !identifier.MatchString(name) {
		return out, ErrEvidence
	}
	var err error
	wire, err := expirationFrame(s)
	if err != nil {
		return out, err
	}
	cmd := exec.CommandContext(ctx, m.c.Binary, "-expire-metadata", "-catalog", m.c.Catalog, "-warehouse", m.c.Warehouse, "-namespace", m.c.Namespace, "-table", name)
	cmd.Env = append([]string(nil), m.c.Env...)
	if err = inheritMutationGuard(cmd); err != nil {
		return out, err
	}
	cmd.Stdin = bytes.NewReader(wire)
	stdout, stderr := &maintenanceOutput{limit: 16384}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err = cmd.Run(); err != nil {
		return out, fmt.Errorf("metadata expiration unresolved: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var reply struct {
		TableUUID, MetadataLocation, Digest string
		SnapshotID                          int64
	}
	if json.Unmarshal(stdout.Bytes(), &reply) != nil || reply.Digest != s.Digest || reply.TableUUID != s.Base.TableUUID || reply.SnapshotID != s.Base.SnapshotID || reply.MetadataLocation == s.Base.MetadataLocation {
		return out, ErrEvidence
	}
	out = TableSnapshot{TableUUID: reply.TableUUID, MetadataLocation: reply.MetadataLocation, SnapshotID: reply.SnapshotID}
	if !validSnapshot(out) {
		return TableSnapshot{}, ErrEvidence
	}
	return out, nil
}

func (m *MaintenanceCommand) objectAction(ctx context.Context, j CleanupJob, action string, count int, out any) error {
	s := j.Selection
	if s.Generation <= 0 || s.Digest != retentionDigest(s, j.Protected) {
		return ErrEvidence
	}
	var index *int
	switch action {
	case "bind":
		if j.State != "prepared" || j.Objects != nil || count != 0 {
			return ErrEvidence
		}
	case "delete-range":
		if j.State != "deleting" || j.Objects == nil || !validCleanupBinding(j, *j.Objects) ||
			count < 1 || count > maxDeleteBatch || j.PhysicalTable == "" && s.Reachability != manifestGraphProof && count != 1 ||
			j.CompletedObjects < 0 || j.CompletedObjects > len(j.Objects.Objects)-count {
			return ErrEvidence
		}
		index = &j.CompletedObjects
	default:
		return ErrEvidence
	}
	request := struct {
		MetadataLocation, Selection string
		Paths                       []string
		Binding                     *CleanupObjectBinding
		Index                       *int
		Count                       int
		ManifestGraph               bool
		Rotation                    *metadataRotation `json:",omitempty"`
	}{s.Base.MetadataLocation, s.Digest, s.CandidateFiles, j.Objects, index, count, s.Reachability == manifestGraphProof, s.Rotation}
	wire, _ := json.Marshal(request)
	if len(wire) > 2<<20 {
		return ErrQueryBudget
	}
	cmd := exec.CommandContext(ctx, m.c.Binary, "-objects", action)
	cmd.Env = append([]string(nil), m.c.Env...)
	if err := inheritMutationGuard(cmd); err != nil {
		return err
	}
	cmd.Stdin = bytes.NewReader(wire)
	stdout, stderr := &maintenanceOutput{limit: 2 << 20}, &maintenanceOutput{limit: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("object %s unresolved: %w: %s", action, err, strings.TrimSpace(stderr.String()))
	}
	if json.Unmarshal(stdout.Bytes(), out) != nil {
		return ErrEvidence
	}
	return nil
}

func (m *MaintenanceCommand) BindObjects(ctx context.Context, j CleanupJob) (CleanupObjectBinding, error) {
	var out CleanupObjectBinding
	if err := m.objectAction(ctx, j, "bind", 0, &out); err != nil {
		return CleanupObjectBinding{}, err
	}
	if !validCleanupBinding(j, out) {
		return CleanupObjectBinding{}, ErrEvidence
	}
	return out, nil
}
func (m *MaintenanceCommand) DeleteObjects(ctx context.Context, j CleanupJob, count int) error {
	var out struct {
		Selection string
		Index     *int
		Count     int
	}
	if err := m.objectAction(ctx, j, "delete-range", count, &out); err != nil {
		return err
	}
	if out.Selection != j.Selection.Digest || out.Index == nil || *out.Index != j.CompletedObjects || out.Count != count {
		return ErrEvidence
	}
	return nil
}

func expirationFrame(s RetentionSelection) ([]byte, error) {
	request := struct {
		TableUUID        string
		MetadataLocation string
		SnapshotID       int64
		Digest           string
		Expire           []int64
		Retain           []int64
		Rotation         *metadataRotation `json:",omitempty"`
	}{s.Base.TableUUID, s.Base.MetadataLocation, s.Base.SnapshotID, s.Digest, s.ExpireSnapshots, s.RetainedSnapshots, s.Rotation}
	wire, _ := json.Marshal(request)
	if len(wire) > 16384 || len(s.Base.MetadataLocation) > 4096 {
		return nil, ErrQueryBudget
	}
	return wire, nil
}
