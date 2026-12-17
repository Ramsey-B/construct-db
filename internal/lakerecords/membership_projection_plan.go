package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

const membershipProjectionPlanVersion = "constructdb-membership-projection-plan-v1"

// MembershipProjectionPlan is the immutable handoff between the bounded local
// builder and Iceberg publication. SourceProof binds the logical source cuts;
// InputProof records the exact downloaded posting objects consumed by the build.
// Artifact paths are relative to the plan directory and are deep-verified again
// immediately before publication.
type MembershipProjectionPlan struct {
	Version      string                         `json:"version"`
	Generation   string                         `json:"generation"`
	Sources      []fieldvalue.MembershipSource  `json:"sources"`
	SourceProof  string                         `json:"source_proof"`
	InputProof   string                         `json:"input_proof"`
	InputObjects int                            `json:"input_objects"`
	RowGroupRows int                            `json:"row_group_rows"`
	Rows         int64                          `json:"rows"`
	Objects      int                            `json:"objects"`
	Artifacts    []MembershipProjectionArtifact `json:"artifacts"`
}

type membershipProjectionInputEvidence struct {
	Digest string `json:"digest"`
	Bytes  int64  `json:"bytes"`
}

// MembershipProjectionInputCut is one protected posting snapshot and the exact
// complete collections selected from it. Several collections can share a shard
// snapshot; the worker scans that physical cut once.
type MembershipProjectionInputCut struct {
	Table       string
	Snapshot    TableSnapshot
	Collections []string
}

func membershipProjectionInputProof(inputGlob string) (string, int, error) {
	matches, err := filepath.Glob(inputGlob)
	if err != nil || len(matches) == 0 {
		return "", 0, errors.Join(err, errors.New("membership projection has no input files"))
	}
	evidence := make([]membershipProjectionInputEvidence, 0, len(matches))
	for _, path := range matches {
		info, statErr := os.Lstat(path)
		if statErr != nil || !info.Mode().IsRegular() {
			return "", 0, errors.Join(statErr, fmt.Errorf("membership input %q is not a regular file", path))
		}
		input, openErr := os.Open(path)
		if openErr != nil {
			return "", 0, openErr
		}
		h := sha256.New()
		bytes, copyErr := io.Copy(h, input)
		closeErr := input.Close()
		if copyErr != nil || closeErr != nil || bytes != info.Size() {
			return "", 0, errors.Join(copyErr, closeErr, errors.New("membership input changed while hashing"))
		}
		evidence = append(evidence, membershipProjectionInputEvidence{Digest: hex.EncodeToString(h.Sum(nil)), Bytes: bytes})
	}
	// Path names are intentionally excluded: the same immutable objects may be
	// rehydrated under a different scratch root after a worker restart.
	sort.Slice(evidence, func(i, j int) bool {
		if evidence[i].Digest == evidence[j].Digest {
			return evidence[i].Bytes < evidence[j].Bytes
		}
		return evidence[i].Digest < evidence[j].Digest
	})
	wire, _ := json.Marshal(evidence)
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:]), len(evidence), nil
}

// BuildMembershipProjectionPlan creates a complete plan in a private sibling
// directory and exposes it with one rename. Absence of manifest.json means no
// publishable handoff exists, even if a worker dies while writing objects.
func BuildMembershipProjectionPlan(ctx context.Context, inputGlob, destination string, sources []fieldvalue.MembershipSource,
	generation string, options MembershipProjectionBuildOptions) (MembershipProjectionPlan, string, error) {
	var plan MembershipProjectionPlan
	if destination == "" || filepath.Base(destination) == "." || filepath.Base(destination) == string(filepath.Separator) {
		return plan, "", ErrEvidence
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		return plan, "", errors.New("membership projection plan destination already exists")
	}
	_, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil {
		return plan, "", err
	}
	if !membershipProjectionGeneration.MatchString(generation) {
		return plan, "", ErrEvidence
	}
	options, err = normalizeMembershipProjectionOptions(options)
	if err != nil {
		return plan, "", err
	}
	inputProof, inputObjects, err := membershipProjectionInputProof(inputGlob)
	if err != nil {
		return plan, "", err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".membership-plan-build-")
	if err != nil {
		return plan, "", err
	}
	defer os.RemoveAll(private)
	artifacts, err := BuildMembershipProjectionSet(ctx, inputGlob, filepath.Join(private, "objects"), options)
	if err != nil {
		return plan, "", err
	}
	return finalizeMembershipProjectionPlan(private, destination, sources, generation, inputProof, inputObjects, options.RowGroupRows, artifacts)
}

func finalizeMembershipProjectionPlan(private, destination string, sources []fieldvalue.MembershipSource, generation,
	inputProof string, inputObjects, rowGroupRows int, artifacts []MembershipProjectionArtifact) (MembershipProjectionPlan, string, error) {
	var plan MembershipProjectionPlan
	proof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil || !membershipProjectionGeneration.MatchString(generation) || len(inputProof) != 64 || inputObjects < 1 {
		return plan, "", errors.Join(err, ErrEvidence)
	}
	rows, err := validMembershipArtifacts(artifacts)
	if err != nil {
		return plan, "", err
	}
	for i := range artifacts {
		relative, relErr := filepath.Rel(private, artifacts[i].Path)
		if relErr != nil || relative == "." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.IsAbs(relative) {
			return plan, "", errors.Join(relErr, ErrEvidence)
		}
		artifacts[i].Path = relative
	}
	plan = MembershipProjectionPlan{Version: membershipProjectionPlanVersion, Generation: generation,
		Sources: sources, SourceProof: proof, InputProof: inputProof, InputObjects: inputObjects,
		RowGroupRows: rowGroupRows, Rows: rows, Objects: len(artifacts), Artifacts: artifacts}
	wire, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return MembershipProjectionPlan{}, "", err
	}
	wire = append(wire, '\n')
	if err = os.WriteFile(filepath.Join(private, "manifest.json"), wire, 0o600); err != nil {
		return MembershipProjectionPlan{}, "", err
	}
	if err = os.Rename(private, destination); err != nil {
		return MembershipProjectionPlan{}, "", err
	}
	for i := range plan.Artifacts {
		plan.Artifacts[i].Path = filepath.Join(destination, plan.Artifacts[i].Path)
	}
	digest := sha256.Sum256(wire)
	return plan, hex.EncodeToString(digest[:]), nil
}

// BuildMembershipProjectionPlanFromSnapshots scans exact protected Iceberg
// posting cuts through the configured engine. The source proof and per-cut
// collection lists prevent shared physical shards from leaking incomplete or
// unrelated collection memberships into the published tenant projection.
func BuildMembershipProjectionPlanFromSnapshots(ctx context.Context, open OpenDB, inputs []MembershipProjectionInputCut,
	destination string, sources []fieldvalue.MembershipSource, generation string,
	options MembershipProjectionBuildOptions) (MembershipProjectionPlan, string, error) {
	var plan MembershipProjectionPlan
	if open == nil || len(inputs) == 0 || len(inputs) > 4096 || destination == "" {
		return plan, "", ErrEvidence
	}
	proof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil || !membershipProjectionGeneration.MatchString(generation) {
		return plan, "", errors.Join(err, ErrEvidence)
	}
	options, err = normalizeMembershipProjectionOptions(options)
	if err != nil {
		return plan, "", err
	}
	expected := make(map[string]map[string]bool)
	for _, source := range sources {
		key := source.Postings.TableUUID + "\x00" + source.Postings.Snapshot
		if expected[key] == nil {
			expected[key] = map[string]bool{}
		}
		expected[key][source.Coverage.Collection] = true
	}
	type inputIdentity struct {
		Table, UUID, Snapshot, Metadata string
		Collections                     []string
	}
	identities := make([]inputIdentity, 0, len(inputs))
	branches, args := make([]string, 0, len(inputs)), make([]any, 0)
	seen := make(map[string]bool, len(inputs))
	for _, input := range inputs {
		key := input.Snapshot.TableUUID + "\x00" + fmtSnapshot(input.Snapshot.SnapshotID)
		collections := append([]string(nil), input.Collections...)
		sort.Strings(collections)
		want := expected[key]
		if !identifier.MatchString(input.Table) || !validSnapshot(input.Snapshot) || seen[key] || len(collections) == 0 || len(want) != len(collections) {
			return plan, "", ErrEvidence
		}
		seen[key] = true
		for index, collection := range collections {
			if collection == "" || !want[collection] || index > 0 && collections[index-1] == collection {
				return plan, "", ErrEvidence
			}
		}
		placeholders := nominationPlaceholders(len(collections))
		branches = append(branches, `SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND digest_key_id=?
AND collection IN (`+placeholders+`)`)
		args = append(args, input.Snapshot.MetadataLocation, input.Snapshot.SnapshotID,
			sources[0].Coverage.Tenant, sources[0].Coverage.Namespace, sources[0].Coverage.DigestKeyID)
		for _, collection := range collections {
			args = append(args, collection)
		}
		identities = append(identities, inputIdentity{input.Table, input.Snapshot.TableUUID,
			fmtSnapshot(input.Snapshot.SnapshotID), input.Snapshot.MetadataLocation, collections})
	}
	if len(seen) != len(expected) {
		return plan, "", ErrEvidence
	}
	sort.Slice(identities, func(i, j int) bool {
		if identities[i].UUID == identities[j].UUID {
			return identities[i].Snapshot < identities[j].Snapshot
		}
		return identities[i].UUID < identities[j].UUID
	})
	wire, _ := json.Marshal(struct {
		SourceProof string
		Inputs      []inputIdentity
	}{proof, identities})
	inputDigest := sha256.Sum256(wire)
	inputProof := hex.EncodeToString(inputDigest[:])
	if _, statErr := os.Stat(destination); !os.IsNotExist(statErr) {
		return plan, "", errors.New("membership projection plan destination already exists")
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".membership-plan-build-")
	if err != nil {
		return plan, "", err
	}
	defer os.RemoveAll(private)
	build := buildMembershipProjectionSetParallel
	sourceSQL := strings.Join(branches, " UNION ALL ")
	var selectedSpool string
	if smallMembershipSources(inputs) {
		build = buildMembershipProjectionSmall
	} else {
		// Shared shards can be large while the selected tenant is tiny. Prove
		// exhaustion under the same protected cuts; never infer tenant size from
		// the unfiltered physical population or from raw record counts.
		spool := filepath.Join(private, "selected-source.parquet")
		small, probeErr := spoolSmallMembershipSource(ctx, open, sourceSQL, args, spool, options)
		if probeErr != nil {
			return plan, "", probeErr
		}
		if small {
			selectedSpool = spool
			build, sourceSQL, args = buildMembershipProjectionSmall, "SELECT * FROM read_parquet(?)", []any{spool}
		} else if removeErr := os.Remove(spool); removeErr != nil {
			return plan, "", removeErr
		}
	}
	artifacts, err := build(ctx, open, sourceSQL, args, filepath.Join(private, "objects"), options)
	if err != nil {
		return plan, "", err
	}
	if selectedSpool != "" {
		if err = os.Remove(selectedSpool); err != nil {
			return plan, "", err
		}
	}
	return finalizeMembershipProjectionPlan(private, destination, sources, generation, inputProof, len(inputs), options.RowGroupRows, artifacts)
}

// LoadMembershipProjectionPlan rejects path substitution, changed Parquet bytes,
// changed row counts or bounds, unordered row groups and overlapping artifact
// ranges before returning artifacts with absolute local paths. The atomic plan
// manifest is written only after construction has deeply proved row uniqueness
// and ordering; SHA-256 revalidation binds recovery to those exact proven bytes
// without repeating the full sort/distinct operation after every restart.
func LoadMembershipProjectionPlan(ctx context.Context, dir string) (MembershipProjectionPlan, string, error) {
	var plan MembershipProjectionPlan
	manifest := filepath.Join(dir, "manifest.json")
	info, err := os.Lstat(manifest)
	if err != nil || !info.Mode().IsRegular() {
		return plan, "", errors.Join(err, errors.New("membership projection manifest must be a regular file"))
	}
	wire, err := os.ReadFile(manifest)
	if err != nil || json.Unmarshal(wire, &plan) != nil || plan.Version != membershipProjectionPlanVersion ||
		!membershipProjectionGeneration.MatchString(plan.Generation) || len(plan.InputProof) != 64 || strings.Trim(plan.InputProof, "0123456789abcdef") != "" ||
		plan.InputObjects < 1 || plan.Objects != len(plan.Artifacts) || plan.Rows < 0 || plan.SourceProof == "" {
		return MembershipProjectionPlan{}, "", errors.Join(err, errors.New("invalid membership projection manifest"))
	}
	proof, err := fieldvalue.MembershipSourceProof(plan.Sources)
	if err != nil || proof != plan.SourceProof {
		return MembershipProjectionPlan{}, "", errors.Join(err, errors.New("membership projection source proof differs"))
	}
	for i := range plan.Artifacts {
		relative := plan.Artifacts[i].Path
		if relative == "" || filepath.IsAbs(relative) || filepath.Clean(relative) != relative ||
			relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return MembershipProjectionPlan{}, "", errors.New("membership projection artifact escapes plan")
		}
		path := filepath.Join(dir, relative)
		artifactInfo, statErr := os.Lstat(path)
		if statErr != nil || !artifactInfo.Mode().IsRegular() {
			return MembershipProjectionPlan{}, "", errors.Join(statErr, errors.New("membership projection artifact must be regular"))
		}
		if plan.RowGroupRows < 2048 || plan.RowGroupRows > 131072 {
			return MembershipProjectionPlan{}, "", errors.New("invalid membership projection row-group bound")
		}
		actual, inspectErr := inspectMembershipProjectionEvidence(ctx, path, plan.RowGroupRows)
		expected := plan.Artifacts[i]
		if inspectErr != nil || actual.Rows != expected.Rows || actual.FileBytes != expected.FileBytes ||
			actual.SHA256 != expected.SHA256 || actual.RowGroups != expected.RowGroups || actual.Lower != expected.Lower || actual.Upper != expected.Upper {
			return MembershipProjectionPlan{}, "", errors.Join(inspectErr, errors.New("membership projection artifact evidence differs"))
		}
		plan.Artifacts[i].Path = path
	}
	rows, err := validMembershipArtifacts(plan.Artifacts)
	if err != nil || rows != plan.Rows {
		return MembershipProjectionPlan{}, "", errors.Join(err, errors.New("membership projection totals differ"))
	}
	digest := sha256.Sum256(wire)
	return plan, hex.EncodeToString(digest[:]), nil
}
