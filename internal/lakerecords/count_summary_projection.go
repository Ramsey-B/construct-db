package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"jsonstorage/internal/fieldvalue"
)

const countSummaryPlanVersion = "constructdb-count-summary-plan-v1"

type CountSummaryArtifact struct {
	Path      string `json:"path"`
	Rows      int64  `json:"rows"`
	FileBytes int64  `json:"file_bytes"`
	SHA256    string `json:"sha256"`
}

// CountSummaryPlan is a rebuildable, immutable handoff. SourceProof binds the
// exact protected occurrence cuts; InputProof binds the exact Parquet bytes read
// by this local build. Publication is intentionally a later atomic step.
type CountSummaryPlan struct {
	Version     string                          `json:"version"`
	Sources     []fieldvalue.CountSummarySource `json:"sources"`
	SourceProof string                          `json:"source_proof"`
	InputProof  string                          `json:"input_proof"`
	Inputs      int                             `json:"inputs"`
	Values      CountSummaryArtifact            `json:"values"`
	Fields      CountSummaryArtifact            `json:"fields"`
	Partitions  []CountSummaryPartition         `json:"partitions,omitempty"`
}

// BuildCountSummaryPlan externally reduces exact occurrence rows into one row
// per typed digest and one row per typed field. It never retains raw values or
// array positions. The destination becomes visible only after both files and
// their cross-file count invariants pass and the input byte proof is unchanged.
func BuildCountSummaryPlan(ctx context.Context, inputGlob, destination string,
	sources []fieldvalue.CountSummarySource, options MembershipProjectionBuildOptions) (CountSummaryPlan, error) {
	var out CountSummaryPlan
	proof, err := fieldvalue.CountSummarySourceProof(sources)
	if err != nil || inputGlob == "" || destination == "" {
		return out, errors.Join(err, ErrEvidence)
	}
	options, err = normalizeMembershipProjectionOptions(options)
	if err != nil {
		return out, err
	}
	if _, err = os.Stat(destination); !os.IsNotExist(err) {
		return out, errors.New("count summary destination already exists")
	}
	inputProof, inputs, err := membershipProjectionInputProof(inputGlob)
	if err != nil {
		return out, err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".count-summary-build-")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(private)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return out, err
	}
	defer db.Close()
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return out, err
	}
	sourceSQL := `SELECT tenant,namespace,collection,field_id,record_id,table_uuid,source_snapshot,
value_type,value_digest,digest_key_id,occurrence_count,extraction_version,normalization_version,known_noise
FROM read_parquet(?)`
	sourceArgs := []any{inputGlob}
	sourceRows, err := validateCountSummaryInputs(ctx, db, sourceSQL, sourceArgs, sources)
	if err != nil {
		return out, err
	}
	valuesPath := filepath.Join(private, "values.parquet")
	fieldsPath := filepath.Join(private, "fields.parquet")
	if err = writeCountSummaryArtifacts(ctx, db, sourceSQL, sourceArgs, private, valuesPath, fieldsPath,
		sourceRows, options.RowGroupRows); err != nil {
		return out, err
	}
	values, err := inspectCountSummaryArtifact(ctx, db, valuesPath, true)
	if err != nil {
		return out, err
	}
	fields, err := inspectCountSummaryArtifact(ctx, db, fieldsPath, false)
	if err != nil {
		return out, err
	}
	if err = verifyCountSummaryFiles(ctx, db, valuesPath, fieldsPath); err != nil {
		return out, err
	}
	afterProof, afterInputs, err := membershipProjectionInputProof(inputGlob)
	if err != nil || afterProof != inputProof || afterInputs != inputs {
		return out, errors.Join(err, errors.New("count summary input changed during build"))
	}
	values.Path, fields.Path = filepath.Base(values.Path), filepath.Base(fields.Path)
	out = CountSummaryPlan{Version: countSummaryPlanVersion, Sources: sources, SourceProof: proof,
		InputProof: inputProof, Inputs: inputs, Values: values, Fields: fields}
	wire, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return CountSummaryPlan{}, err
	}
	wire = append(wire, '\n')
	if err = os.WriteFile(filepath.Join(private, "manifest.json"), wire, 0o600); err != nil {
		return CountSummaryPlan{}, err
	}
	if err = os.Rename(private, destination); err != nil {
		return CountSummaryPlan{}, err
	}
	out.Values.Path = filepath.Join(destination, out.Values.Path)
	out.Fields.Path = filepath.Join(destination, out.Fields.Path)
	return out, nil
}

// CountSummaryInputCut is one protected occurrence snapshot and the exact
// collections selected from that physical shard. The caller must retain its
// protection for the build; Iceberg snapshot identity supplies the immutable
// input proof and every output is still bound to CountSummarySourceProof.
type CountSummaryInputCut struct {
	spark       *projectionPreparation
	table       string
	transitions map[string]*countTransition
	Snapshot    TableSnapshot
	Collections []string
}

// BuildCountSummaryPlanFromSnapshots is the production-shaped builder. It reads
// only the supplied protected Iceberg snapshots, validates their collection
// vector against the source descriptor, and emits the same deeply verified plan
// as the local Parquet compatibility path.
func BuildCountSummaryPlanFromSnapshots(ctx context.Context, open OpenDB, inputs []CountSummaryInputCut,
	destination string, sources []fieldvalue.CountSummarySource,
	options MembershipProjectionBuildOptions) (CountSummaryPlan, error) {
	var out CountSummaryPlan
	proof, err := fieldvalue.CountSummarySourceProof(sources)
	if err != nil || open == nil || len(inputs) == 0 || destination == "" {
		return out, errors.Join(err, ErrEvidence)
	}
	options, err = normalizeMembershipProjectionOptions(options)
	if err != nil {
		return out, err
	}
	if _, err = os.Stat(destination); !os.IsNotExist(err) {
		return out, errors.New("count summary destination already exists")
	}
	expected := make(map[string]map[string]bool)
	sourceByCollection := make(map[string]fieldvalue.CountSummarySource, len(sources))
	for _, source := range sources {
		key := source.Occurrences.TableUUID + "\x00" + source.Occurrences.Snapshot
		if expected[key] == nil {
			expected[key] = map[string]bool{}
		}
		expected[key][source.Coverage.Collection] = true
		if _, duplicate := sourceByCollection[source.Coverage.Collection]; duplicate {
			return out, ErrEvidence
		}
		sourceByCollection[source.Coverage.Collection] = source
	}
	type inputIdentity struct {
		UUID, Snapshot, Metadata string
		Collections              []string
	}
	identities := make([]inputIdentity, 0, len(inputs))
	units := make([]countSummaryBuildUnit, 0, len(sources))
	seen := make(map[string]bool, len(inputs))
	for _, input := range inputs {
		key := input.Snapshot.TableUUID + "\x00" + fmtSnapshot(input.Snapshot.SnapshotID)
		collections := append([]string(nil), input.Collections...)
		sort.Strings(collections)
		want := expected[key]
		if !validSnapshot(input.Snapshot) || seen[key] || len(collections) == 0 || len(collections) != len(want) {
			return out, ErrEvidence
		}
		seen[key] = true
		for index, collection := range collections {
			if collection == "" || !want[collection] || index > 0 && collections[index-1] == collection {
				return out, ErrEvidence
			}
		}
		for _, collection := range collections {
			source, ok := sourceByCollection[collection]
			if !ok {
				return out, ErrEvidence
			}
			unitWire, _ := json.Marshal(struct {
				Source   fieldvalue.CountSummarySource
				UUID     string
				Snapshot int64
				Metadata string
			}{source, input.Snapshot.TableUUID, input.Snapshot.SnapshotID, input.Snapshot.MetadataLocation})
			unitDigest := sha256.Sum256(unitWire)
			units = append(units, countSummaryBuildUnit{Collection: collection, Source: source,
				spark: input.spark, table: input.table, transition: input.transitions[collection],
				InputProof: hex.EncodeToString(unitDigest[:]),
				SourceSQL: `SELECT tenant,namespace,collection,field_id,record_id,table_uuid,source_snapshot,
value_type,value_digest,digest_key_id,occurrence_count,extraction_version,normalization_version,known_noise
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND digest_key_id=? AND collection=?`,
				SourceArgs: []any{input.Snapshot.MetadataLocation, input.Snapshot.SnapshotID,
					source.Coverage.Tenant, source.Coverage.Namespace, source.Coverage.DigestKeyID, collection}})
		}
		identities = append(identities, inputIdentity{UUID: input.Snapshot.TableUUID,
			Snapshot: fmtSnapshot(input.Snapshot.SnapshotID), Metadata: input.Snapshot.MetadataLocation, Collections: collections})
	}
	if len(seen) != len(expected) {
		return out, ErrEvidence
	}
	sort.Slice(identities, func(i, j int) bool {
		if identities[i].UUID == identities[j].UUID {
			return identities[i].Snapshot < identities[j].Snapshot
		}
		return identities[i].UUID < identities[j].UUID
	})
	identityWire, _ := json.Marshal(struct {
		SourceProof string
		Inputs      []inputIdentity
	}{proof, identities})
	identityDigest := sha256.Sum256(identityWire)
	inputProof := hex.EncodeToString(identityDigest[:])
	sort.Slice(units, func(i, j int) bool { return units[i].Collection < units[j].Collection })
	if len(units) != len(sources) {
		return out, ErrEvidence
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".count-summary-build-")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(private)
	checkpointRoot := options.CheckpointDir
	if checkpointRoot == "" {
		checkpointRoot, err = os.MkdirTemp(filepath.Dir(destination), ".count-summary-checkpoints-")
		if err != nil {
			return out, err
		}
		defer os.RemoveAll(checkpointRoot)
	}
	artifacts, err := buildCountSummaryUnits(ctx, open, checkpointRoot, units, options)
	if err != nil {
		return out, err
	}
	out, err = assembleCountSummaryUnits(ctx, private, artifacts, sources, inputProof, len(inputs))
	if err != nil {
		return out, err
	}
	if err = writeCountSummaryManifest(private, out); err != nil {
		return CountSummaryPlan{}, err
	}
	if err = os.Rename(private, destination); err != nil {
		return CountSummaryPlan{}, err
	}
	resolveCountSummaryPartitionPaths(&out, destination)
	return out, nil
}

type countSummaryBuildUnit struct {
	spark      *projectionPreparation
	table      string
	transition *countTransition
	Collection string
	Source     fieldvalue.CountSummarySource
	InputProof string
	SourceSQL  string
	SourceArgs []any
}

type countSummaryUnitArtifacts struct {
	Collection string
	Values     CountSummaryArtifact
	Fields     CountSummaryArtifact
}

type countSummaryUnitResult struct {
	artifacts countSummaryUnitArtifacts
	err       error
}

// buildCountSummaryUnits makes collection the durable work boundary. Count
// summaries never aggregate across collections, so this is an exact algebraic
// decomposition rather than a sampling or approximation. A completed unit is
// source/input-proof bound and deeply reverified before reuse. Cancellation can
// therefore discard only the collection currently being reduced.
func buildCountSummaryUnits(ctx context.Context, open OpenDB, checkpointRoot string,
	units []countSummaryBuildUnit, options MembershipProjectionBuildOptions) ([]countSummaryUnitArtifacts, error) {
	if open == nil || checkpointRoot == "" || len(units) == 0 {
		return nil, ErrEvidence
	}
	if err := os.MkdirAll(checkpointRoot, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(options.TempDir, 0o700); err != nil {
		return nil, err
	}
	workers := projectionWorkerCount(options, len(units))
	if workers < 1 {
		return nil, ErrEvidence
	}
	workerOptions := options
	workerOptions.Threads = 1
	workerOptions.MemoryMiB = options.MemoryMiB / workers
	workerOptions.SpillMiB = options.SpillMiB / workers
	workerOptions.CheckpointDir = ""
	spillRoot, err := os.MkdirTemp(options.TempDir, ".count-summary-units-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(spillRoot)

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan countSummaryBuildUnit, len(units))
	results := make(chan countSummaryUnitResult, len(units))
	for _, unit := range units {
		jobs <- unit
	}
	close(jobs)
	var group sync.WaitGroup
	group.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer group.Done()
			configured := workerOptions
			configured.TempDir = filepath.Join(spillRoot, fmt.Sprintf("worker-%d", worker))
			setupErr := os.MkdirAll(configured.TempDir, 0o700)
			for unit := range jobs {
				if setupErr != nil {
					results <- countSummaryUnitResult{err: setupErr}
					continue
				}
				artifacts, unitErr := loadOrBuildCountSummaryUnit(workCtx, open, checkpointRoot, unit, configured)
				results <- countSummaryUnitResult{artifacts: artifacts, err: unitErr}
			}
		}(worker)
	}
	completed := make([]countSummaryUnitArtifacts, 0, len(units))
	var firstErr error
	for range units {
		result := <-results
		if result.err != nil && firstErr == nil {
			firstErr = result.err
			cancel()
		}
		if result.err == nil {
			completed = append(completed, result.artifacts)
		}
	}
	group.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	sort.Slice(completed, func(i, j int) bool { return completed[i].Collection < completed[j].Collection })
	if len(completed) != len(units) {
		return nil, ErrEvidence
	}
	return completed, nil
}

func countSummaryUnitDir(root, collection string) string {
	digest := sha256.Sum256([]byte(collection))
	return filepath.Join(root, "collection-"+hex.EncodeToString(digest[:]))
}

func loadOrBuildCountSummaryUnit(ctx context.Context, open OpenDB, root string,
	unit countSummaryBuildUnit, options MembershipProjectionBuildOptions) (countSummaryUnitArtifacts, error) {
	var out countSummaryUnitArtifacts
	if open == nil || unit.Collection == "" || unit.SourceSQL == "" || len(unit.InputProof) != 64 ||
		strings.Trim(unit.InputProof, "0123456789abcdef") != "" || unit.Source.Coverage.Collection != unit.Collection {
		return out, ErrEvidence
	}
	proof, err := fieldvalue.CountSummarySourceProof([]fieldvalue.CountSummarySource{unit.Source})
	if err != nil {
		return out, err
	}
	destination := countSummaryUnitDir(root, unit.Collection)
	checkpointKey := countSummaryCheckpointKey(proof, unit.InputProof)
	partial := filepath.Join(root, "records-"+checkpointKey)
	var db *sql.DB
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	local := func() error {
		if db != nil {
			return nil
		}
		var openErr error
		db, openErr = sql.Open("duckdb", "")
		if openErr != nil {
			return openErr
		}
		db.SetMaxOpenConns(1)
		return configureMembershipProjectionDB(ctx, db, options)
	}
	load := func() (countSummaryUnitArtifacts, error) {
		// Verification shares the worker's configured memory/spill envelope.
		// Opening an additional default engine here would evade that budget for
		// every parallel checkpoint load or completed collection.
		if loadErr := local(); loadErr != nil {
			return countSummaryUnitArtifacts{}, loadErr
		}
		plan, _, loadErr := loadCountSummaryPlan(ctx, db, destination)
		if loadErr != nil || plan.SourceProof != proof || plan.InputProof != unit.InputProof ||
			len(plan.Sources) != 1 || plan.Sources[0].Coverage.Collection != unit.Collection {
			return countSummaryUnitArtifacts{}, errors.Join(loadErr, ErrEvidence)
		}
		return countSummaryUnitArtifacts{Collection: unit.Collection, Values: plan.Values, Fields: plan.Fields}, nil
	}
	loadAndSave := func() (countSummaryUnitArtifacts, error) {
		result, loadErr := load()
		if loadErr == nil && options.CountSummaryCheckpoints != nil {
			loadErr = options.CountSummaryCheckpoints.Save(ctx, checkpointKey, destination)
		}
		return result, loadErr
	}
	if _, statErr := os.Stat(filepath.Join(destination, "manifest.json")); statErr == nil {
		return loadAndSave()
	} else if !os.IsNotExist(statErr) {
		return out, statErr
	}
	if options.CountSummaryCheckpoints != nil {
		found, restoreErr := options.CountSummaryCheckpoints.Restore(ctx, checkpointKey, destination)
		if restoreErr != nil {
			return out, restoreErr
		}
		if found {
			return load()
		}
	}
	private, err := os.MkdirTemp(root, ".collection-build-")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(private)
	valuesPath, fieldsPath := filepath.Join(private, "values.parquet"), filepath.Join(private, "fields.parquet")
	if unit.spark != nil {
		task := countTask{Table: unit.table, Source: unit.Source, Input: unit.InputProof, Transition: unit.transition}
		if err = timeCountSummaryPhase(ctx, "count_summary_spark", func() error {
			return unit.spark.prepareCounts(ctx, task, valuesPath, fieldsPath, int64(options.SpillMiB)<<20)
		}); err != nil {
			return out, withBackgroundStage("count_summary_spark", err)
		}
		if err = local(); err != nil {
			return out, err
		}
		for _, path := range []string{valuesPath, fieldsPath} {
			var invalid int64
			c := unit.Source.Coverage
			err = db.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet(?)
WHERE tenant IS DISTINCT FROM ? OR namespace IS DISTINCT FROM ? OR collection IS DISTINCT FROM ? OR digest_key_id IS DISTINCT FROM ?`,
				path, c.Tenant, c.Namespace, c.Collection, c.DigestKeyID).Scan(&invalid)
			if err != nil || invalid != 0 {
				return out, errors.Join(err, ErrEvidence)
			}
		}
	} else {
		parts, err := prepareCountSummaryRecordParts(ctx, open, unit, options, partial, checkpointKey)
		if err != nil {
			return out, err
		}
		if err = local(); err != nil {
			return out, err
		}
		if err = timeCountSummaryPhase(ctx, "count_summary_finish", func() error {
			return finishCountSummaryArtifacts(ctx, db, parts, private, valuesPath, fieldsPath, options.RowGroupRows)
		}); err != nil {
			return out, err
		}
	}
	values, err := inspectCountSummaryArtifact(ctx, db, valuesPath, true)
	if err != nil {
		return out, err
	}
	fields, err := inspectCountSummaryArtifact(ctx, db, fieldsPath, false)
	if err != nil {
		return out, err
	}
	if unit.spark != nil && (values.Rows == 0) != (unit.Source.Coverage.ExpectedRecords == 0) {
		return out, ErrEvidence
	}
	if err = verifyCountSummaryFiles(ctx, db, valuesPath, fieldsPath); err != nil {
		return out, err
	}
	values.Path, fields.Path = filepath.Base(values.Path), filepath.Base(fields.Path)
	plan := CountSummaryPlan{Version: countSummaryPlanVersion,
		Sources: []fieldvalue.CountSummarySource{unit.Source}, SourceProof: proof,
		InputProof: unit.InputProof, Inputs: 1, Values: values, Fields: fields}
	if err = writeCountSummaryManifest(private, plan); err != nil {
		return out, err
	}
	if err = os.Rename(private, destination); err != nil {
		// A concurrent builder may have won the atomic checkpoint publication.
		// Accept only its independently verified, identical source-bound result.
		if _, statErr := os.Stat(filepath.Join(destination, "manifest.json")); statErr == nil {
			return loadAndSave()
		}
		return out, err
	}
	// The newly built files have already passed the same deep checks used on
	// restore. Avoid decoding and hashing the entire output a second time.
	values.Path = filepath.Join(destination, values.Path)
	fields.Path = filepath.Join(destination, fields.Path)
	_ = os.RemoveAll(partial)
	if options.CountSummaryCheckpoints != nil {
		if err = options.CountSummaryCheckpoints.Save(ctx, checkpointKey, destination); err != nil {
			return out, err
		}
	}
	return countSummaryUnitArtifacts{Collection: unit.Collection, Values: values, Fields: fields}, nil
}

func writeCountSummaryManifest(dir string, plan CountSummaryPlan) error {
	wire, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	wire = append(wire, '\n')
	return os.WriteFile(filepath.Join(dir, "manifest.json"), wire, 0o600)
}

const countSummaryPartitionTargetRows int64 = 2_000_000

// writeCountSummaryArtifacts first fans occurrence rows into record-hash ranges
// without aggregating them. Each range is then reduced independently to tiny
// value and field partials. This keeps the largest record/value DISTINCT state
// proportional to a range rather than the tenant corpus; the final merge never
// reads record-level rows. Noise classification extrema travel with each partial,
// so consistency is checked across all records/ranges without rescanning the
// remote source. The transient fanout is removed before publication.
func writeCountSummaryArtifacts(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	private, valuesPath, fieldsPath string, sourceRows int64, rowGroupRows int) error {
	parts, err := writeCountSummaryRecordParts(ctx, db, sourceSQL, sourceArgs, private, sourceRows, rowGroupRows)
	if err != nil {
		return err
	}
	if err = finishCountSummaryArtifacts(ctx, db, parts, private, valuesPath, fieldsPath, rowGroupRows); err != nil {
		return err
	}
	return errors.Join(os.RemoveAll(filepath.Dir(parts.values())), os.RemoveAll(filepath.Dir(parts.fields())))
}

func finishCountSummaryArtifacts(ctx context.Context, db *sql.DB, parts countSummaryRecordParts,
	private, valuesPath, fieldsPath string, rowGroupRows int) error {
	if parts.Partitions == 0 {
		// A verified empty source still needs typed, immutable artifacts and a
		// source-bound receipt. Do not drop its collection from the coverage proof.
		for i, path := range []string{valuesPath, fieldsPath} {
			if _, err := db.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE count_summary_empty (`+countSummaryColumns(i == 0)+`)`); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `COPY count_summary_empty TO '`+membershipSQLString(path)+`' (FORMAT PARQUET,COMPRESSION ZSTD)`); err != nil {
				return err
			}
		}
		_, err := db.ExecContext(ctx, `DROP TABLE count_summary_empty`)
		return err
	}
	err := timeCountSummaryPhase(ctx, "count_summary_digest_merge", func() error {
		return mergeCountSummaryValues(ctx, db, parts.values(), private, valuesPath, parts.Partitions, rowGroupRows)
	})
	if err != nil {
		return err
	}
	fieldsQuery := `COPY (WITH value_stats AS MATERIALIZED (
 SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,
        sum(memberships)::BIGINT memberships,sum(occurrences)::BIGINT occurrences,
        count(*)::BIGINT distinct_values,count(*) FILTER(WHERE memberships>1)::BIGINT duplicate_values,
        max(memberships)::BIGINT max_multiplicity
 FROM read_parquet(?) GROUP BY tenant,namespace,collection,field_id,value_type,digest_key_id
), record_stats AS MATERIALIZED (
 SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,
        sum(keyed_records)::BIGINT keyed_records,max(max_values_per_record)::BIGINT max_values_per_record
 FROM read_parquet(?) GROUP BY tenant,namespace,collection,field_id,value_type,digest_key_id
)
SELECT v.tenant,v.namespace,v.collection,v.field_id,v.value_type,v.digest_key_id,r.keyed_records,
       v.occurrences,v.memberships,v.distinct_values,v.duplicate_values,v.max_multiplicity,r.max_values_per_record
FROM value_stats v JOIN record_stats r USING(tenant,namespace,collection,field_id,value_type,digest_key_id)
ORDER BY tenant,namespace,collection,field_id,value_type,digest_key_id) TO '` +
		membershipSQLString(fieldsPath) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, rowGroupRows)
	if _, err = db.ExecContext(ctx, fieldsQuery, valuesPath, parts.fields()); err != nil {
		return withBackgroundStage("count_summary_field_merge", err)
	}
	return nil
}

func writeCountSummaryRecordParts(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	private string, sourceRows int64, rowGroupRows int) (countSummaryRecordParts, error) {
	if sourceRows < 0 {
		return countSummaryRecordParts{}, ErrEvidence
	}
	if sourceRows == 0 {
		return countSummaryRecordParts{dir: private}, nil
	}
	work := filepath.Join(private, "record-ranges")
	if err := os.Mkdir(work, 0o700); err != nil {
		return countSummaryRecordParts{}, err
	}
	partitions := countSummaryPartitions(sourceRows)
	var ranges []string
	err := timeCountSummaryPhase(ctx, "count_summary_record_route", func() (err error) {
		ranges, err = partitionCountSummaryRows(ctx, db, sourceSQL, sourceArgs, work,
			countSummaryRecordColumns, "record_id", partitions, rowGroupRows)
		return err
	})
	if err != nil {
		return countSummaryRecordParts{}, err
	}
	return reduceCountSummaryRecordRanges(ctx, db, private, ranges, partitions, rowGroupRows)
}

func countSummaryPartitions(sourceRows int64) int {
	partitions := 1
	for int64(partitions)*countSummaryPartitionTargetRows < sourceRows && partitions < 4096 {
		partitions *= 2
	}
	return partitions
}

func reduceCountSummaryRecordRanges(ctx context.Context, db *sql.DB, private string, ranges []string,
	partitions, rowGroupRows int) (countSummaryRecordParts, error) {
	out := countSummaryRecordParts{dir: private}
	if len(ranges) == 0 || len(ranges) > partitions {
		return out, ErrEvidence
	}
	work := filepath.Join(private, "record-ranges")
	valueParts, fieldParts := filepath.Join(private, "value-parts"), filepath.Join(private, "field-parts")
	for _, dir := range []string{valueParts, fieldParts} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			return out, err
		}
	}
	for index, recordRange := range ranges {
		input := filepath.Join(recordRange, "*.parquet")
		if err := createCountSummaryMembers(ctx, db, `SELECT * FROM read_parquet(?,hive_partitioning=false)`, []any{input}, false); err != nil {
			return out, err
		}
		valuePart := filepath.Join(valueParts, fmt.Sprintf("part-%04d.parquet", index))
		valueQuery := `COPY (SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id,
       count(*)::BIGINT memberships,sum(occurrences)::BIGINT occurrences,
       bool_and(min_noise) min_noise,bool_or(max_noise) max_noise
FROM count_summary_members
GROUP BY tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
ORDER BY tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id) TO '` +
			membershipSQLString(valuePart) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, rowGroupRows)
		if _, err := db.ExecContext(ctx, valueQuery); err != nil {
			return out, withBackgroundStage("count_summary_value_partial", err)
		}
		fieldPart := filepath.Join(fieldParts, fmt.Sprintf("part-%04d.parquet", index))
		fieldQuery := `COPY (SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,
       count(*)::BIGINT keyed_records,max(value_count)::BIGINT max_values_per_record
FROM (SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,record_id,count(*)::BIGINT value_count
      FROM count_summary_members GROUP BY tenant,namespace,collection,field_id,value_type,digest_key_id,record_id) records
GROUP BY tenant,namespace,collection,field_id,value_type,digest_key_id
ORDER BY tenant,namespace,collection,field_id,value_type,digest_key_id) TO '` +
			membershipSQLString(fieldPart) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, rowGroupRows)
		if _, err := db.ExecContext(ctx, fieldQuery); err != nil {
			return out, withBackgroundStage("count_summary_field_partial", err)
		}
		if _, err := db.ExecContext(ctx, `DROP TABLE count_summary_members`); err != nil {
			return out, err
		}
		if err := os.RemoveAll(recordRange); err != nil {
			return out, err
		}
	}
	if err := os.RemoveAll(work); err != nil {
		return out, err
	}
	out.Partitions = partitions
	return out, nil
}

// Record partitions make parent deduplication local, but each value can appear
// in every record partition. Route its partials through a second bounded radix
// fanout so noise validation and exact value reduction share one digest owner.
// Final ordering uses a disk-capable sort without a second global hash table.
func mergeCountSummaryValues(ctx context.Context, db *sql.DB, valueGlob, private, dest string, partitions, rowGroupRows int) error {
	if partitions == 1 {
		return reduceCountSummaryValueRange(ctx, db, valueGlob, dest, rowGroupRows)
	}
	ranges, err := partitionCountSummaryRows(ctx, db, "SELECT * FROM read_parquet(?)", []any{valueGlob},
		filepath.Join(private, "value-ranges"), countSummaryValueKeys+",memberships,occurrences,min_noise,max_noise", "value_digest", partitions, rowGroupRows)
	if err != nil {
		return withBackgroundStage("count_summary_value_partition", err)
	}
	merged := filepath.Join(private, "value-reduced")
	if err = os.Mkdir(merged, 0o700); err != nil {
		return err
	}
	for index, valueRange := range ranges {
		part := filepath.Join(merged, fmt.Sprintf("part-%04d.parquet", index))
		if err = reduceCountSummaryValueRange(ctx, db, filepath.Join(valueRange, "*.parquet"), part, rowGroupRows); err != nil {
			return err
		}
		if err = os.RemoveAll(valueRange); err != nil {
			return err
		}
	}
	query := `COPY (SELECT * FROM read_parquet(?) ORDER BY ` + countSummaryValueKeys + `) TO '` +
		membershipSQLString(dest) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, rowGroupRows)
	if _, err = db.ExecContext(ctx, query, filepath.Join(merged, "*.parquet")); err != nil {
		return withBackgroundStage("count_summary_value_order", err)
	}
	return os.RemoveAll(merged)
}

const countSummaryValueKeys = "tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id"

func reduceCountSummaryValueRange(ctx context.Context, db *sql.DB, input, dest string, rowGroupRows int) error {
	// Keep both extrema across record partitions. A boolean OR alone would hide
	// disagreement between records that share a digest.
	var mixedNoise int64
	if err := db.QueryRowContext(ctx, `SELECT count(*)::BIGINT FROM (
SELECT `+countSummaryValueKeys+`
FROM read_parquet(?,hive_partitioning=false) GROUP BY `+countSummaryValueKeys+`
HAVING bool_and(min_noise)<>bool_or(max_noise))`, input).Scan(&mixedNoise); err != nil {
		return withBackgroundStage("count_summary_noise_merge", err)
	}
	if mixedNoise != 0 {
		return fmt.Errorf("%w: count summary mixed noise classifications=%d", ErrEvidence, mixedNoise)
	}
	valuesQuery := `COPY (SELECT ` + countSummaryValueKeys + `,
       sum(memberships)::BIGINT memberships,sum(occurrences)::BIGINT occurrences,bool_or(max_noise) known_noise
FROM read_parquet(?,hive_partitioning=false) GROUP BY ` + countSummaryValueKeys + `
ORDER BY ` + countSummaryValueKeys + `) TO '` +
		membershipSQLString(dest) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, rowGroupRows)
	if _, err := db.ExecContext(ctx, valuesQuery, input); err != nil {
		return withBackgroundStage("count_summary_value_merge", err)
	}
	return nil
}

// Limit concurrently buffered Parquet writers independently of collection size.
// A single PARTITION_BY over up to 4096 buckets can exhaust a 256-MiB engine
// before any aggregation starts. Radix fanout reads the remote source once, then
// splits only local private files, at most four children at a time. Every parent
// record always reaches the same final hash bucket, preserving exact DISTINCT
// membership and keyed-record counts. Intermediate files are reclaimed after a
// successful split; none are query authority or reusable completed checkpoints.
const countSummaryRecordColumns = countSummaryValueKeys + ",record_id,occurrence_count,known_noise"
const countSummaryRadixFanout = 4

func partitionCountSummaryRows(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	work, columns, key string, partitions, rowGroupRows int) ([]string, error) {
	if db == nil || partitions < 1 || partitions > 4096 || partitions&(partitions-1) != 0 || rowGroupRows < 1 {
		return nil, ErrEvidence
	}
	if err := configureCountSummaryRouting(ctx, db); err != nil {
		return nil, err
	}
	modulus := min(partitions, countSummaryRadixFanout)
	children, rows, err := writeCountSummarySplit(ctx, db, sourceSQL, sourceArgs, work, columns, key, modulus, rowGroupRows)
	if err != nil || rows == 0 {
		return nil, errors.Join(err, ErrEvidence)
	}
	return splitCountSummaryRanges(ctx, db, children, columns, key, modulus, partitions, rowGroupRows)
}

func configureCountSummaryRouting(ctx context.Context, db *sql.DB) error {
	// Flush input batches before they can monopolize the worker memory budget.
	// The four-writer bound also avoids thousands of tiny files from evicting
	// hundreds of writers on each flush. This is a dedicated build connection.
	_, err := db.ExecContext(ctx, `SET partitioned_write_flush_threshold=32768`)
	return err
}

func writeCountSummarySplit(ctx context.Context, db *sql.DB, source string, args []any, dir, columns, key string,
	modulus, rowGroupRows int) ([]string, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	query := `COPY (SELECT ` + columns + `,hash(` + key + `)%` + fmt.Sprint(modulus) + ` record_bucket
FROM (` + source + `) count_summary_source) TO '` + membershipSQLString(dir) +
		fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d,PARTITION_BY(record_bucket))`, rowGroupRows)
	var written int64
	if err := db.QueryRowContext(ctx, query, args...).Scan(&written); err != nil {
		return nil, 0, withBackgroundStage("count_summary_partition", err)
	}
	children, err := filepath.Glob(filepath.Join(dir, "record_bucket=*"))
	if err != nil || written < 0 || (written == 0) != (len(children) == 0) || len(children) > countSummaryRadixFanout {
		return nil, 0, errors.Join(err, ErrEvidence)
	}
	return children, written, nil
}

func splitCountSummaryRanges(ctx context.Context, db *sql.DB, children []string, columns, key string,
	modulus, partitions, rowGroupRows int) ([]string, error) {
	if modulus == partitions {
		return children, nil
	}
	next := min(partitions, modulus*countSummaryRadixFanout)
	var leaves []string
	for _, child := range children {
		input := filepath.Join(child, "*.parquet")
		files, err := filepath.Glob(input)
		if err != nil || len(files) == 0 {
			return nil, errors.Join(err, ErrEvidence)
		}
		nested, rows, err := writeCountSummarySplit(ctx, db, `SELECT * FROM read_parquet(?,hive_partitioning=false)`,
			[]any{input}, filepath.Join(child, "split"), columns, key, next, rowGroupRows)
		if err != nil || rows == 0 {
			return nil, errors.Join(err, ErrEvidence)
		}
		nested, err = splitCountSummaryRanges(ctx, db, nested, columns, key, next, partitions, rowGroupRows)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if err := os.Remove(file); err != nil {
				return nil, err
			}
		}
		leaves = append(leaves, nested...)
	}
	return leaves, nil
}

func validateCountSummaryInputs(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	sources []fieldvalue.CountSummarySource) (int64, error) {
	expected := make(map[string]fieldvalue.CountSummarySource, len(sources))
	for _, source := range sources {
		expected[source.Coverage.Collection] = source
	}
	rows, err := db.QueryContext(ctx, `SELECT tenant,namespace,collection,table_uuid,source_snapshot,digest_key_id,
extraction_version,normalization_version,count(*)::BIGINT,
count(*) FILTER(WHERE field_id='' OR record_id='' OR length(value_digest)<>64 OR occurrence_count<1 OR
 (known_noise AND value_type<>'string'))::BIGINT
FROM (`+sourceSQL+`) count_summary_source GROUP BY tenant,namespace,collection,table_uuid,source_snapshot,digest_key_id,
extraction_version,normalization_version`, sourceArgs...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	seen := make(map[string]bool, len(sources))
	var totalRows int64
	for rows.Next() {
		var tenant, namespace, collection, sourceTable, sourceSnapshot, digestKey, extraction, normalization string
		var count, invalid int64
		if err = rows.Scan(&tenant, &namespace, &collection, &sourceTable, &sourceSnapshot, &digestKey,
			&extraction, &normalization, &count, &invalid); err != nil {
			return 0, err
		}
		source, ok := expected[collection]
		coverage := source.Coverage
		// A complete producer-bound occurrence snapshot can contain unchanged
		// source units extracted at older raw cuts. Their origin is provenance,
		// not the collection coverage revision. Legacy/unbound inputs retain
		// the strict single-origin check; wrong table/policy still always fails.
		legacy := source.ContentRevision == ""
		if !ok || legacy && seen[collection] || count < 1 || invalid != 0 || coverage.ExpectedRecords == 0 || tenant != coverage.Tenant || namespace != coverage.Namespace ||
			sourceTable != coverage.Source.TableUUID || sourceSnapshot == "" || legacy && sourceSnapshot != coverage.Source.Snapshot || digestKey != coverage.DigestKeyID ||
			extraction != coverage.Extraction || normalization != coverage.Normalization {
			return 0, ErrEvidence
		}
		seen[collection] = true
		totalRows += count
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	for collection, source := range expected {
		// Only explicitly complete zero-record coverage may be absent. Missing
		// data for a populated source must not become a successful empty result.
		if !seen[collection] && (!source.Coverage.Complete() || source.Coverage.ExpectedRecords != 0) {
			return 0, ErrEvidence
		}
	}
	return totalRows, nil
}

func inspectCountSummaryArtifact(ctx context.Context, db *sql.DB, path string, values bool) (CountSummaryArtifact, error) {
	order := "tenant,namespace,collection,field_id,value_type,digest_key_id"
	if values {
		order = "tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id"
	}
	return inspectCountSummaryOrderedArtifact(ctx, path, order)
}

func inspectCountSummaryOrderedArtifact(ctx context.Context, path, order string) (CountSummaryArtifact, error) {
	rows, err := verifyProjectionOrderWithEmpty(ctx, path, strings.Split(order, ","), true)
	if err != nil {
		return CountSummaryArtifact{}, withBackgroundStage("count_summary_order_verify", err)
	}
	return countFileReceipt(path, rows)
}

func countFileReceipt(path string, rows int64) (CountSummaryArtifact, error) {
	out := CountSummaryArtifact{Rows: rows}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 {
		return CountSummaryArtifact{}, errors.Join(err, ErrEvidence)
	}
	out.Path, out.FileBytes = path, info.Size()
	file, err := os.Open(path)
	if err != nil {
		return CountSummaryArtifact{}, err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	if err = errors.Join(copyErr, file.Close()); err != nil {
		return CountSummaryArtifact{}, err
	}
	out.SHA256 = hex.EncodeToString(hash.Sum(nil))
	return out, nil
}

func verifyCountSummaryFiles(ctx context.Context, db *sql.DB, valuesPath, fieldsPath string) error {
	query := `WITH value_stats AS (
 SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,
 sum(memberships)::BIGINT memberships,sum(occurrences)::BIGINT occurrences,count(*)::BIGINT distinct_values,
 count(*) FILTER(WHERE memberships>1)::BIGINT duplicate_values,max(memberships)::BIGINT max_multiplicity,
 count(*) FILTER(WHERE memberships<1 OR occurrences<memberships OR length(value_digest)<>64 OR
                  (known_noise AND value_type<>'string'))::BIGINT invalid
 FROM read_parquet(?) GROUP BY tenant,namespace,collection,field_id,value_type,digest_key_id
), differences AS (
 SELECT v.*,f.keyed_records,f.max_values_per_record FROM value_stats v FULL OUTER JOIN read_parquet(?) f
 USING(tenant,namespace,collection,field_id,value_type,digest_key_id)
	 WHERE v.field_id IS NULL OR f.field_id IS NULL OR
	       v.invalid<>0 OR v.memberships IS DISTINCT FROM f.memberships OR v.occurrences IS DISTINCT FROM f.occurrences OR
       v.distinct_values<>f.distinct_values OR v.duplicate_values<>f.duplicate_values OR
       v.max_multiplicity<>f.max_multiplicity OR f.keyed_records<1 OR f.keyed_records>f.memberships OR
       f.max_values_per_record<1 OR f.max_values_per_record>f.distinct_values
)
SELECT count(*)::BIGINT FROM differences`
	var differences int64
	if err := db.QueryRowContext(ctx, query, valuesPath, fieldsPath).Scan(&differences); err != nil || differences != 0 {
		return errors.Join(err, fmt.Errorf("count summary cross-file differences=%d", differences))
	}
	return nil
}

func validCountSummaryArtifact(artifact CountSummaryArtifact) bool {
	return artifact.Rows >= 0 && artifact.FileBytes > 0 && len(artifact.SHA256) == 64 &&
		strings.Trim(artifact.SHA256, "0123456789abcdef") == "" && artifact.Path != ""
}

func sameCountSummaryArtifact(left, right CountSummaryArtifact) bool {
	return left.Rows == right.Rows && left.FileBytes == right.FileBytes && left.SHA256 == right.SHA256
}

// LoadCountSummaryPlan deep-verifies the immutable handoff before a publisher
// may register its files. Local paths in the manifest are fixed basenames, so a
// caller cannot substitute an unrelated artifact outside the plan directory.
func LoadCountSummaryPlan(ctx context.Context, dir string) (CountSummaryPlan, string, error) {
	spill, err := os.MkdirTemp("", "count-summary-verify-")
	if err != nil {
		return CountSummaryPlan{}, "", err
	}
	defer os.RemoveAll(spill)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return CountSummaryPlan{}, "", err
	}
	defer db.Close()
	options, err := normalizeMembershipProjectionOptions(MembershipProjectionBuildOptions{TempDir: spill})
	if err != nil {
		return CountSummaryPlan{}, "", err
	}
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return CountSummaryPlan{}, "", err
	}
	return loadCountSummaryPlan(ctx, db, dir)
}

func loadCountSummaryPlan(ctx context.Context, db *sql.DB, dir string) (CountSummaryPlan, string, error) {
	var plan CountSummaryPlan
	wire, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil || len(wire) > 8<<20 || json.Unmarshal(wire, &plan) != nil ||
		len(plan.InputProof) != 64 || strings.Trim(plan.InputProof, "0123456789abcdef") != "" || plan.Inputs < 1 {
		return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
	}
	if plan.Version == countSummaryPartitionPlanVersion {
		return loadPartitionedCountSummaryPlan(ctx, db, dir, plan, wire)
	}
	if plan.Version != countSummaryPlanVersion || len(plan.Partitions) != 0 ||
		plan.Values.Path != "values.parquet" || plan.Fields.Path != "fields.parquet" ||
		!validCountSummaryArtifact(plan.Values) || !validCountSummaryArtifact(plan.Fields) {
		return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
	}
	proof, err := fieldvalue.CountSummarySourceProof(plan.Sources)
	if err != nil || proof != plan.SourceProof {
		return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
	}
	valuesPath := filepath.Join(dir, plan.Values.Path)
	fieldsPath := filepath.Join(dir, plan.Fields.Path)
	values, err := inspectCountSummaryArtifact(ctx, db, valuesPath, true)
	if err != nil || !sameCountSummaryArtifact(values, plan.Values) {
		return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
	}
	fields, err := inspectCountSummaryArtifact(ctx, db, fieldsPath, false)
	if err != nil || !sameCountSummaryArtifact(fields, plan.Fields) {
		return CountSummaryPlan{}, "", errors.Join(err, ErrEvidence)
	}
	if err = verifyCountSummaryFiles(ctx, db, valuesPath, fieldsPath); err != nil {
		return CountSummaryPlan{}, "", err
	}
	plan.Values.Path, plan.Fields.Path = valuesPath, fieldsPath
	digest := sha256.Sum256(wire)
	return plan, hex.EncodeToString(digest[:]), nil
}
