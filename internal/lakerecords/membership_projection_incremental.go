package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/fieldvalue"
	"net/url"
	"os"
)

// Only metadata lives here. Payloads and the atomic read snapshot remain in the
// existing bucket/Iceberg table. A working state can precede navigation authority
// when source coverage changes during publication; it is never itself queryable.
type membershipFragment struct {
	Source fieldvalue.MembershipSource `json:"source"`
	Files  []BulkRegistrationFile      `json:"files"`
}
type membershipBuildState struct {
	Table     string               `json:"table"`
	UUID      string               `json:"uuid"`
	Snapshot  int64                `json:"snapshot"`
	Fragments []membershipFragment `json:"fragments"`
}
type membershipPendingPublication struct {
	Request bulkRegisterRequest  `json:"request"`
	State   membershipBuildState `json:"state"`
}

func membershipSameSource(a, b fieldvalue.MembershipSource) bool {
	ap, ae := fieldvalue.MembershipSourceProof([]fieldvalue.MembershipSource{a})
	bp, be := fieldvalue.MembershipSourceProof([]fieldvalue.MembershipSource{b})
	return ae == nil && be == nil && ap == bp
}

func (s membershipBuildState) projection(namespace, tenant string) (fieldvalue.MembershipProjection, error) {
	p := fieldvalue.MembershipProjection{Tenant: tenant, Namespace: namespace,
		Projection: fieldvalue.SourceCut{TableUUID: s.UUID, Snapshot: strconv.FormatInt(s.Snapshot, 10)},
		Layout:     fieldvalue.MembershipProjectionVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion}
	seen := map[string]bool{}
	for _, fragment := range s.Fragments {
		if fragment.Source.Coverage.Namespace != namespace || fragment.Source.Coverage.Tenant != tenant || len(fragment.Files) == 0 {
			return p, ErrEvidence
		}
		p.Sources = append(p.Sources, fragment.Source)
		for _, f := range fragment.Files {
			if !validProjectionArtifactLocation(f.Source) || f.ETag == "" || f.Bytes <= 0 || f.Rows < 0 || len(f.Digest) != 64 || seen[f.Source] || f.Partition != nil {
				return p, ErrEvidence
			}
			seen[f.Source] = true
			p.Rows += f.Rows
			p.Objects++
		}
	}
	var err error
	p.SourceProof, err = fieldvalue.MembershipSourceProof(p.Sources)
	if err != nil || !identifier.MatchString(s.Table) {
		return p, ErrEvidence
	}
	p.Generation = "g_" + p.SourceProof
	p.DigestKeyID = p.Sources[0].Coverage.DigestKeyID
	if !p.Complete() {
		return p, ErrEvidence
	}
	return p, nil
}

func (a *Admission) membershipBuild(ctx context.Context, tenant string) (membershipBuildState, *membershipPendingPublication, error) {
	var state membershipBuildState
	var stateWire, pendingWire []byte
	err := a.control.QueryRowContext(ctx, `SELECT build_state,pending_publication FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&stateWire, &pendingWire)
	if err != nil {
		return state, nil, err
	}
	if len(stateWire) > 8<<20 || len(pendingWire) > 8<<20 {
		return state, nil, ErrEvidence
	}
	if len(stateWire) != 0 {
		if json.Unmarshal(stateWire, &state) != nil {
			return state, nil, ErrEvidence
		}
		if _, err = state.projection(a.namespace, tenant); err != nil {
			return state, nil, err
		}
	}
	var pending *membershipPendingPublication
	if len(pendingWire) != 0 {
		pending = &membershipPendingPublication{}
		if json.Unmarshal(pendingWire, pending) != nil || pending.Request.Mode != "replace_owned" || pending.Request.ExpectedSnapshot != state.Snapshot && !pending.Request.Bootstrap {
			return state, nil, ErrEvidence
		}
	}
	return state, pending, nil
}

func (a *Admission) saveMembershipPending(ctx context.Context, work membershipProjectionWork, base membershipBuildState, pending membershipPendingPublication) error {
	wire, err := json.Marshal(pending)
	if err != nil || len(wire) > 8<<20 {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_work SET pending_publication=$5::jsonb
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()
AND pending_publication IS NULL AND COALESCE((build_state->>'snapshot')::bigint,0)=$4`, a.namespace, work.Tenant, work.Attempt, base.Snapshot, wire)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 1 {
		return errors.Join(err, ErrConflict)
	}
	return nil
}

// A lost native reply replays this durable S3-only intent. No local temporary
// file, current source cut or newer generation is substituted during recovery.
func (l *MembershipProjectionLake) resolveMembershipPending(ctx context.Context, work membershipProjectionWork, pending *membershipPendingPublication) (membershipBuildState, error) {
	if l.owned == nil || pending == nil {
		return membershipBuildState{}, ErrEvidence
	}
	state := pending.State
	after, err := l.owned(ctx, pending.Request)
	if err != nil {
		return state, err
	}
	state.Snapshot = after
	if state.UUID != pending.Request.ExpectedUUID || state.Table != pending.Request.Table {
		return state, ErrEvidence
	}
	if _, err = state.projection(l.admission.namespace, work.Tenant); err != nil {
		return state, err
	}
	wire, err := json.Marshal(state)
	if err != nil || len(wire) > 8<<20 {
		return state, ErrEvidence
	}
	result, err := l.admission.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_work
SET build_state=$4::jsonb,pending_publication=NULL
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()
AND pending_publication->'request'->>'operation'=$5`, l.admission.namespace, work.Tenant, work.Attempt, wire, pending.Request.Operation)
	if err != nil {
		return state, err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 1 {
		return state, errors.Join(err, ErrConflict)
	}
	return state, nil
}

// Upload only a changed collection's deep-verified plan, with write-once keys.
// All durable receipts exist before the native commit intent is saved.
func (l *MembershipProjectionLake) uploadMembershipPlan(ctx context.Context, dir, tableRoot string) (membershipFragment, error) {
	var fragment membershipFragment
	plan, _, err := LoadMembershipProjectionPlan(ctx, dir)
	if err != nil || len(plan.Sources) != 1 {
		return fragment, errors.Join(err, ErrEvidence)
	}
	publisher := l.admission.store.projectionPublisher
	if publisher == nil {
		return fragment, ErrEvidence
	}
	fragment.Source = plan.Sources[0]
	locationRoot, err := url.Parse(tableRoot)
	if err != nil || locationRoot.Scheme != "s3" || locationRoot.Host != publisher.bucket || locationRoot.RawQuery != "" || locationRoot.Fragment != "" || locationRoot.User != nil {
		return fragment, ErrEvidence
	}
	for _, artifact := range plan.Artifacts {
		if err = verifyMembershipFragmentScope(artifact.Path, fragment.Source); err != nil {
			return fragment, err
		}
		location := strings.TrimRight(tableRoot, "/") + fmt.Sprintf("/data/membership/%s/%s.parquet", plan.SourceProof, artifact.SHA256)
		receipt, err := publisher.uploadOwned(ctx, location, artifact.Path, artifact.SHA256, artifact.FileBytes, artifact.Rows)
		if err != nil {
			return fragment, err
		}
		fragment.Files = append(fragment.Files, receipt)
	}
	return fragment, nil
}

// Constant scope columns must be proved for every row group before a file gets
// collection ownership. Hash verification already binds the complete file bytes.
// No old projection data is consulted to certify a new collection fragment.
func verifyMembershipFragmentScope(path string, source fieldvalue.MembershipSource) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	r, err := parquetfile.NewParquetReader(f)
	if err != nil {
		f.Close()
		return err
	}
	defer r.Close()
	for column, want := range map[string]string{"tenant": source.Coverage.Tenant, "namespace": source.Coverage.Namespace, "collection": source.Coverage.Collection, "digest_key_id": source.Coverage.DigestKeyID} {
		index := r.MetaData().Schema.ColumnIndexByName(column)
		if index < 0 {
			return ErrEvidence
		}
		for i := 0; i < r.NumRowGroups(); i++ {
			chunk, e := r.MetaData().RowGroup(i).ColumnChunk(index)
			if e != nil {
				return e
			}
			stats, e := chunk.Statistics()
			if e != nil {
				return e
			}
			if stats == nil || !stats.HasMinMax() || !stats.HasNullCount() || stats.NullCount() != 0 || string(stats.EncodeMin()) != want || string(stats.EncodeMax()) != want {
				return fmt.Errorf("membership fragment scope differs: %s: %w", column, ErrEvidence)
			}
		}
	}
	return nil
}

func membershipPending(base membershipBuildState, table string, before TableSnapshot, sources []fieldvalue.MembershipSource, changed map[string]membershipFragment) (membershipPendingPublication, error) {
	p := membershipPendingPublication{Request: bulkRegisterRequest{Table: table, Mode: "replace_owned", ExpectedUUID: before.TableUUID, ExpectedSnapshot: before.SnapshotID, Bootstrap: base.Snapshot == 0}, State: membershipBuildState{Table: table, UUID: before.TableUUID}}
	if base.Snapshot != 0 && (base.Table != table || base.UUID != before.TableUUID || base.Snapshot != before.SnapshotID) {
		return p, ErrConflict
	}
	old := map[string]membershipFragment{}
	for _, f := range base.Fragments {
		old[f.Source.Coverage.Collection] = f
	}
	for _, source := range sources {
		collection := source.Coverage.Collection
		prior, exists := old[collection]
		delete(old, collection)
		if exists && membershipSameSource(prior.Source, source) {
			prior.Source = source
			p.State.Fragments = append(p.State.Fragments, prior)
			continue
		}
		next, ok := changed[collection]
		if !ok || !membershipSameSource(next.Source, source) {
			return p, ErrEvidence
		}
		p.State.Fragments = append(p.State.Fragments, next)
		p.Request.Files = append(p.Request.Files, next.Files...)
		for _, f := range prior.Files {
			p.Request.Removed = append(p.Request.Removed, f.Source)
		}
	}
	for _, prior := range old {
		for _, f := range prior.Files {
			p.Request.Removed = append(p.Request.Removed, f.Source)
		}
	}
	sort.Strings(p.Request.Removed)
	sort.Slice(p.State.Fragments, func(i, j int) bool {
		return p.State.Fragments[i].Source.Coverage.Collection < p.State.Fragments[j].Source.Coverage.Collection
	})
	if len(p.Request.Files) == 0 && len(p.Request.Removed) == 0 || len(p.Request.Files) > 4096 || len(p.Request.Removed) > 4096 {
		return p, ErrEvidence
	}
	wire, _ := json.Marshal(p)
	p.Request.Operation = "membership-" + hashString(string(wire))
	return p, nil
}

func (publisher *projectionPublisher) uploadOwned(ctx context.Context, location, path, digest string, size, rows int64) (BulkRegistrationFile, error) {
	key, keyErr := publisher.key(location)
	if keyErr != nil {
		return BulkRegistrationFile{}, keyErr
	}
	if err := publisher.publish(ctx, location, path); err != nil {
		return BulkRegistrationFile{}, err
	}
	head, e := publisher.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(publisher.bucket), Key: aws.String(key)})
	if e != nil {
		return BulkRegistrationFile{}, e
	}
	if head == nil || aws.ToInt64(head.ContentLength) != size || head.Metadata[projectionDigestKey] != digest || aws.ToString(head.ETag) == "" {
		return BulkRegistrationFile{}, ErrEvidence
	}
	return BulkRegistrationFile{Source: location, Digest: digest, Rows: rows, Bytes: size, ETag: aws.ToString(head.ETag), VersionID: aws.ToString(head.VersionId)}, nil
}
