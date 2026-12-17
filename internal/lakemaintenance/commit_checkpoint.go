package lakemaintenance

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// MaxPreparedCommitBytes bounds the catalog delta in the private pipe and the
// single PostgreSQL job slot. Manifest lists and rewritten data stay in S3.
const MaxPreparedCommitBytes = 256 << 10

type preparedCatalogCommit struct {
	Requirements table.Requirements `json:"requirements"`
	Updates      table.Updates      `json:"updates"`
}

// Older workers could obtain a permit before the catalog delta was saved. A
// metadata-only replace competes under the old main/UUID CAS. Its own manifest
// list references exactly the same immutable data and delete manifests with
// their original sequence numbers. Whichever commit wins makes the other stale.
func fenceLegacyCommit(ctx context.Context, c Config, catalog *strictCatalog, base *table.Table, id table.Identifier, out *Result) error {
	parent := base.CurrentSnapshot()
	ref := base.Metadata().Ref()
	lastSequence := base.Metadata().LastSequenceNumber()
	lastSlash := strings.LastIndex(parent.ManifestList, "/")
	if !strings.HasPrefix(parent.ManifestList, "s3://") || lastSlash <= len("s3://") || ref.SnapshotID != parent.SnapshotID || ref.SnapshotRefType != table.BranchRef || lastSequence == 1<<63-1 {
		return ErrConflict
	}
	fs, err := base.FS(ctx)
	if err != nil {
		return err
	}
	manifests, err := parent.Manifests(fs)
	if err != nil {
		return err
	}
	for _, manifest := range manifests {
		if manifest.SequenceNum() < 0 || manifest.SequenceNum() > parent.SequenceNumber || manifest.MinSequenceNum() < 0 {
			return ErrConflict
		}
	}
	var nonce [8]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	newID := int64(binary.BigEndian.Uint64(nonce[:]) >> 1)
	if newID == 0 || base.Metadata().SnapshotByID(newID) != nil {
		return ErrConflict
	}
	manifestList := parent.ManifestList[:lastSlash+1] + fmt.Sprintf("snap-%d-recovery.avro", newID)
	writer, err := fs.(icebergio.WriteFileIO).Create(manifestList) // constructed as boundedIO by Compact
	if err != nil {
		return err
	}
	sequence := lastSequence + 1
	writeErr := iceberg.WriteManifestList(2, writer, newID, &parent.SnapshotID, &sequence, 0, manifests)
	if err = errors.Join(writeErr, writer.Close()); err != nil {
		return err
	}
	props := iceberg.Properties{operationProperty: c.Operation, dataLayoutProperty: c.DataLayout,
		"jsonstorage.maintenance.recovery": "equivalent-manifest-list-v1", recordIdentityProperty: recordIdentityVersion}
	if recordContentSchema(base.Schema()) {
		props[recordContentProperty] = recordContentVersion
	}
	if parent.Summary != nil {
		for key, value := range parent.Summary.Properties {
			if strings.HasPrefix(key, "total-") {
				props[key] = value
			}
		}
	}
	schemaID := base.Schema().ID
	snapshot := &table.Snapshot{SnapshotID: newID, ParentSnapshotID: &parent.SnapshotID, SequenceNumber: sequence,
		TimestampMs: max(time.Now().UnixMilli(), parent.TimestampMs), ManifestList: manifestList, SchemaID: &schemaID,
		Summary: &table.Summary{Operation: table.OpReplace, Properties: props}}
	value := func(p *int64) int64 {
		if p != nil {
			return *p
		}
		return 0
	}
	minKeep := 0
	if ref.MinSnapshotsToKeep != nil {
		minKeep = *ref.MinSnapshotsToKeep
	}
	plan := preparedCatalogCommit{
		Requirements: table.Requirements{catalog.uuidRequirement, table.AssertRefSnapshotID("main", &out.Before)},
		Updates: table.Updates{table.NewAddSnapshotUpdate(snapshot), table.NewSetSnapshotRefUpdate("main", newID, table.BranchRef,
			value(ref.MaxRefAgeMs), value(ref.MaxSnapshotAgeMs), minKeep)},
	}
	wire, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	c.PreparedCommit = string(wire)
	return replayPreparedCommit(ctx, c, catalog, base, id, out)
}

func replayPreparedCommit(ctx context.Context, c Config, catalog *strictCatalog, base *table.Table, id table.Identifier, out *Result) error {
	var plan preparedCatalogCommit
	if len(c.PreparedCommit) > MaxPreparedCommitBytes || json.Unmarshal([]byte(c.PreparedCommit), &plan) != nil || len(plan.Updates) != 2 {
		return errors.New("invalid prepared maintenance update")
	}
	// A rewrite may only add its named child snapshot and advance main to it.
	// Validate the serialized updates even though the coordinator owns the
	// checkpoint. Never allow replay to apply a schema, property or tag change.
	var target, main int64
	for _, update := range plan.Updates {
		encoded, err := json.Marshal(update)
		if err != nil {
			return err
		}
		switch update.Action() {
		case table.UpdateAddSnapshot:
			var add struct {
				Snapshot table.Snapshot `json:"snapshot"`
			}
			if json.Unmarshal(encoded, &add) != nil || add.Snapshot.ParentSnapshotID == nil || *add.Snapshot.ParentSnapshotID != out.Before ||
				add.Snapshot.SnapshotID <= 0 || add.Snapshot.SnapshotID == out.Before || add.Snapshot.ManifestList == "" || add.Snapshot.Summary == nil {
				return ErrConflict
			}
			properties := add.Snapshot.Summary.Properties
			if properties[operationProperty] != c.Operation || properties[scopeProperty] != out.Scope ||
				properties[dataLayoutProperty] != c.DataLayout ||
				properties[kindProperty] != c.Kind && (c.Kind != "data" || properties[kindProperty] != "") {
				return ErrConflict
			}
			target = add.Snapshot.SnapshotID
		case table.UpdateSetSnapshotRef:
			var ref struct {
				Name     string `json:"ref-name"`
				Type     string `json:"type"`
				Snapshot int64  `json:"snapshot-id"`
			}
			if json.Unmarshal(encoded, &ref) != nil || ref.Name != "main" || ref.Type != "branch" {
				return ErrConflict
			}
			main = ref.Snapshot
		default:
			return ErrConflict
		}
	}
	if target == 0 || target != main {
		return ErrConflict
	}
	expectedBase, _ := json.Marshal(table.AssertRefSnapshotID("main", &out.Before))
	expectedUUID, _ := json.Marshal(catalog.uuidRequirement)
	var baseBound, uuidBound bool
	for _, requirement := range plan.Requirements {
		if err := requirement.Validate(base.Metadata()); err != nil {
			return errors.Join(ErrConflict, err)
		}
		encoded, err := json.Marshal(requirement)
		if err != nil {
			return err
		}
		baseBound = baseBound || string(encoded) == string(expectedBase)
		uuidBound = uuidBound || string(encoded) == string(expectedUUID)
	}
	if !baseBound || !uuidBound {
		return ErrConflict
	}
	catalog.prepared = c.PreparedCommit
	_, _, commitErr := catalog.CommitTable(ctx, id, plan.Requirements, plan.Updates)
	verified, err := catalog.LoadTable(ctx, id)
	if err != nil {
		return errors.Join(ErrUnknown, commitErr, err)
	}
	if verified.Metadata().TableUUID() != base.Metadata().TableUUID() || verified.CurrentSnapshot() == nil {
		return errors.Join(ErrUnknown, commitErr)
	}
	after, found, err := findOperation(verified, c.Operation, c.Kind, out.Scope, c.DataLayout)
	if err != nil {
		return errors.Join(ErrUnknown, err)
	}
	if found && after == target && verified.CurrentSnapshot().SnapshotID == target {
		out.After, out.Replayed = after, true
		return nil
	}
	if !found && verified.CurrentSnapshot().SnapshotID != out.Before {
		return errors.Join(ErrConflict, ErrBaseSuperseded)
	}
	return errors.Join(ErrUnknown, commitErr)
}
