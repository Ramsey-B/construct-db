package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type schemaFile struct {
	Path              string
	Spec              int
	Partition         string
	Sequence, Records int64
	Bytes             int64
	Deletes           []string
	Unit              schemacatalog.SourceUnit
	RangeStart        int64 `json:",omitempty"`
	RangeEnd          int64 `json:",omitempty"`
}

const schemaSourceRangeRows int64 = 8192

func (f schemaFile) unitEnd() int64 {
	if f.RangeEnd == 0 {
		return f.Records
	}
	return f.RangeEnd
}

func (f schemaFile) validSchemaRange() bool {
	if f.RangeEnd == 0 {
		return f.RangeStart == 0
	}
	return f.Records > schemaSourceRangeRows && f.RangeStart >= 0 && f.RangeStart%schemaSourceRangeRows == 0 && f.RangeStart < f.Records &&
		f.RangeEnd == f.RangeStart+min(schemaSourceRangeRows, f.Records-f.RangeStart)
}

func (f schemaFile) unitID() string {
	file := hashString(f.Path)
	if f.RangeEnd == 0 {
		return file
	}
	// Keep the sealed inventory ordered by file hash and offset. The inventory
	// ordering and row identity checks reject even a colliding file prefix.
	return file[:48] + fmt.Sprintf("%016x", f.RangeStart)
}

type schemaPhysicalPageRow struct {
	position, revision, rawBytes int64
	id, digest                   string
	raw                          []byte
}

var errUnitFallback = errors.New("native unit layout requires exact snapshot fallback")

// Iceberg v2 scan planning: position deletes require matching partition spec
// and values, and data sequence <= delete sequence. File-path matching is done
// by the caller. https://iceberg.apache.org/spec/#scan-planning
func positionDeleteApplies(file, del *schemaFile) bool {
	return file != nil && del != nil && file.Sequence <= del.Sequence && file.Spec == del.Spec && file.Partition == del.Partition
}

// Native immutable file identity + applicable position-delete identities is the
// reuse proof. No record-ID inventory, raw scan or bucket listing is performed.
// Equality deletes and unsupported file layouts use the ordinary Iceberg reader.
func (s *schemaSnapshot) Units(ctx context.Context) (units []schemacatalog.SourceUnit, supported bool, result error) {
	files := map[string]*schemaFile{}
	result = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, snap TableSnapshot) error {
		if snap.SnapshotID == 0 {
			return nil
		}
		var raw []byte
		if e := db.QueryRowContext(ctx, `SELECT CASE WHEN octet_length(content)<=8388608 THEN content ELSE NULL END FROM read_blob(?)`, snap.MetadataLocation).Scan(&raw); e != nil {
			return e
		}
		decoded, e := retentionMetadataJSON(raw, 8<<20)
		if e != nil {
			return e
		}
		var m retentionMetadata
		if json.Unmarshal(decoded, &m) != nil || m.Version != 2 || m.UUID != snap.TableUUID {
			return ErrEvidence
		}
		var layout struct {
			Specs []struct {
				ID     int `json:"spec-id"`
				Fields []struct {
					Transform string `json:"transform"`
				} `json:"fields"`
			} `json:"partition-specs"`
		}
		if json.Unmarshal(decoded, &layout) != nil {
			return ErrEvidence
		}
		allowed := map[int]int{}
		for _, spec := range layout.Specs {
			if len(spec.Fields) == 0 {
				allowed[spec.ID] = 0
			} else if len(spec.Fields) == 1 && strings.HasPrefix(spec.Fields[0].Transform, "bucket[") {
				allowed[spec.ID] = 1
			}
		}
		list := ""
		for _, v := range m.Snapshots {
			if v.ID == snap.SnapshotID {
				if list != "" {
					return ErrEvidence
				}
				list = v.ManifestList
			}
		}
		if !retentionAvroPath(snap.MetadataLocation, list) {
			return ErrEvidence
		}
		rows, e := db.QueryContext(ctx, `SELECT manifest_path,manifest_length,sequence_number,partition_spec_id FROM read_avro(?) LIMIT ?`, list, schemacatalog.MaxSourceUnits+1)
		if e != nil {
			return e
		}
		type manifest struct {
			path string
			seq  int64
			spec int
		}
		var manifests []manifest
		seen := map[string]bool{}
		var bytes int64
		for rows.Next() {
			var v manifest
			var size int64
			if e = rows.Scan(&v.path, &size, &v.seq, &v.spec); e != nil {
				rows.Close()
				return e
			}
			if _, ok := allowed[v.spec]; !ok {
				rows.Close()
				return errUnitFallback
			}
			if !retentionAvroPath(snap.MetadataLocation, v.path) || seen[v.path] || size < 1 || v.seq < 0 {
				rows.Close()
				return ErrEvidence
			}
			seen[v.path] = true
			if size > (8<<20)-bytes {
				rows.Close()
				return errUnitFallback
			}
			bytes += size
			manifests = append(manifests, v)
			if len(manifests) > schemacatalog.MaxSourceUnits || bytes > 8<<20 {
				rows.Close()
				return errUnitFallback
			}
		}
		if e = errors.Join(rows.Err(), rows.Close()); e != nil {
			return e
		}
		var deletes []*schemaFile
		live := map[string]bool{}
		entries := 0
		for _, mf := range manifests {
			for after := ""; ; {
				page, e := s.manifestEntriesPage(ctx, db, snap, mf.path, after)
				if e != nil {
					return e
				}
				for _, member := range page.Entries {
					status, content, seq, format := member.Status, member.Content, member.Sequence, member.Format
					v := &schemaFile{Path: member.Path, Records: member.Records, Bytes: member.Bytes, Partition: member.Partition}
					entries++
					if entries > schemacatalog.MaxSourceUnits {
						return errUnitFallback
					}
					if status < 0 || status > 2 || content < 0 || content > 2 || v.Records < 0 || v.Bytes < 1 || !retentionPayloadPath(snap.MetadataLocation, v.Path) {
						return ErrEvidence
					}
					if status == 2 {
						continue
					}
					var part map[string]*int32
					if allowed[mf.spec] == 0 {
						part = map[string]*int32{}
					} else if json.Unmarshal([]byte(v.Partition), &part) != nil || len(part) != allowed[mf.spec] {
						return errUnitFallback
					}
					canonical, _ := json.Marshal(part)
					v.Partition = string(canonical)
					v.Spec = mf.spec
					if live[v.Path] {
						return ErrEvidence
					}
					live[v.Path] = true
					if !strings.EqualFold(format, "parquet") || content == 2 {
						return errUnitFallback
					}
					if seq.Valid {
						v.Sequence = seq.Int64
					} else if status == 1 {
						v.Sequence = mf.seq
					} else {
						return errUnitFallback
					}
					if v.Sequence < 0 || v.Sequence > mf.seq {
						return ErrEvidence
					}
					if content == 0 {
						files[v.Path] = v
					} else {
						deletes = append(deletes, v)
					}
				}
				if page.Done {
					break
				}
				after = page.Next
			}
		}
		// Position deletes name their target file. Sequence <= is the Iceberg v2
		// applicability rule; deleted/retired targets need no contribution. Grouped
		// target discovery reads only delete metadata, not records in data files.
		links := 0
		for _, del := range deletes {
			var seenRows int64
			for after := ""; ; {
				page, e := s.deleteTargetsPage(ctx, db, snap, del.Path, after)
				if e != nil {
					return e
				}
				for _, v := range page.Entries {
					target, lo, hi, n, nonnull := v.Path, v.Low, v.High, v.Rows, v.Nonnull
					links++
					if links > schemacatalog.MaxSourceUnits {
						return errUnitFallback
					}
					if n < 1 || n != nonnull || lo < 0 || hi < lo || n > del.Records-seenRows || !retentionPayloadPath(snap.MetadataLocation, target) {
						return ErrEvidence
					}
					seenRows += n
					if file := files[target]; positionDeleteApplies(file, del) {
						if hi >= file.Records {
							return ErrEvidence
						}
						file.Deletes = append(file.Deletes, del.Path)
					}
				}
				if page.Done {
					break
				}
				after = page.Next
			}
			if seenRows != del.Records {
				return ErrEvidence
			}
		}
		return nil
	})
	if errors.Is(result, errUnitFallback) {
		return nil, false, nil
	}
	if result != nil {
		return nil, false, result
	}
	s.units = map[string]*schemaFile{}
	for _, file := range files {
		sort.Strings(file.Deletes)
		wire, _ := json.Marshal([]any{"iceberg-position-units-v2", s.cut.tables[s.collection.CollectionID].TableUUID, file.Path, file.Sequence, file.Spec, file.Partition, file.Records, file.Bytes, file.Deletes})
		file.Unit = schemacatalog.SourceUnit{ID: schemacatalog.UnitDigest(file.Path), Version: schemacatalog.UnitDigest(string(wire)), MaxRecords: file.Records, MaxBytes: file.Bytes}
		s.units[file.Unit.ID] = file
		units = append(units, file.Unit)
	}
	sort.Slice(units, func(i, j int) bool { return units[i].ID < units[j].ID })
	return units, true, nil
}

// Only a file resolved from this protected snapshot can be opened. Explicit
// Parquet inputs avoid the pinned engine's ineffective filename pruning. Position
// deletes are applied before paging; equality/unknown layouts never reach here.
func (s *schemaSnapshot) UnitPage(ctx context.Context, unit schemacatalog.SourceUnit, after string, limit int) (page schemacatalog.RecordPage, result error) {
	defer func() { result = withBackgroundStage("schema_unit_page", result) }()
	file := s.units[unit.ID]
	var deletes sourceUnitDeleteWalk
	if s.inventory != nil {
		file = &schemaFile{}
		if err := s.inventoryValue(ctx, s.inventory.build, "unit", unit.ID, file); err != nil {
			return page, withBackgroundStage("schema_unit_inventory_value", err)
		}
		parent := hashString(file.Path)
		first, err := s.inventoryRows(ctx, s.inventory.build, "link", "", parent, sourceUnitDeletePage)
		if err != nil {
			return page, withBackgroundStage("schema_unit_inventory_links", err)
		}
		deletes = inventoryUnitDeletes(s.cut.tables[s.collection.CollectionID], *file, func(ctx context.Context, after string, limit int) ([]nativeInventoryRow, error) {
			if after == "" {
				return first, nil
			}
			return s.inventoryRows(ctx, s.inventory.build, "link", after, parent, limit)
		})
		// The common one-page case can reject damaged metadata before acquiring
		// an engine. Reuse that page below, without a second control read. Wider
		// sets are verified to completion before any source rows are exposed.
		if len(first) < sourceUnitDeletePage {
			if err = deletes(ctx, func([]string) error { return nil }); err != nil {
				if errors.Is(err, ErrEvidence) {
					err = errors.Join(err, s.invalidateInventory(ctx, s.inventory.build))
				}
				return page, withBackgroundStage("schema_unit_version", err)
			}
		}
	}
	if file == nil || file.Unit != unit || !file.validSchemaRange() || limit < 1 || limit > schemacatalog.InferencePageRecords || len(after) > 4096 {
		return page, withBackgroundStage("schema_unit_descriptor", ErrEvidence)
	}
	if deletes == nil {
		deletes = inlineUnitDeletes(file.Deletes)
	}
	physicalCursor := after == "" || strings.HasPrefix(after, "row:")
	start := file.RangeStart
	if !physicalCursor && file.RangeEnd != 0 {
		return page, withBackgroundStage("schema_unit_cursor", ErrEvidence)
	}
	if physicalCursor && after != "" {
		var err error
		start, err = strconv.ParseInt(strings.TrimPrefix(after, "row:"), 10, 64)
		if err != nil || start < file.RangeStart || start > file.unitEnd() {
			return page, withBackgroundStage("schema_unit_cursor", ErrEvidence)
		}
	}
	page.Done = true
	result = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, _ TableSnapshot) error {
		return withSourceUnit(ctx, db, file, deletes, func(unit nativeSourceUnit) error {
			if physicalCursor {
				var e error
				page, e = schemaPhysicalSourcePage(ctx, db, file, s.collection, start, limit, unit.sql, unit.args)
				return e
			}
			query := `SELECT r.file_row_number,r.record_id,r.revision,r.content_hash,r.raw_bytes FROM ` + unit.sql + ` r WHERE r.tenant_id=? AND r.collection_id=? AND NOT r.deleted`
			args := append(unit.args, s.collection.TenantID, s.collection.CollectionID)
			query += ` AND r.record_id>?`
			args = append(args, after)
			query += ` ORDER BY r.record_id`
			query += ` LIMIT ?`
			args = append(args, limit+1)
			rows, e := db.QueryContext(ctx, query, args...)
			if e != nil {
				return withBackgroundStage("schema_unit_query", e)
			}
			defer rows.Close()
			previous := after
			bytes := 0
			for rows.Next() {
				var r schemacatalog.InferenceRecord
				var position int64
				var revision int64
				var digest string
				if e = rows.Scan(&position, &r.ID, &revision, &digest, &r.Raw); e != nil {
					return withBackgroundStage("schema_unit_scan", e)
				}
				if _, e = (jsonprofile.RecordKey{Collection: s.collection, RecordID: r.ID}).Encoding(); e != nil {
					return withBackgroundStage("schema_unit_record_identity", e)
				}
				if r.ID <= previous {
					return withBackgroundStage("schema_unit_order", ErrEvidence)
				}
				if revision < 1 {
					return withBackgroundStage("schema_unit_revision", ErrEvidence)
				}
				if hashString(string(r.Raw)) != digest {
					return withBackgroundStage("schema_unit_content_hash", ErrEvidence)
				}
				if len(r.Raw) > schemacatalog.InferencePageBytes {
					return ErrQueryBudget
				}
				if len(page.Records) == limit || bytes+len(r.Raw) > schemacatalog.InferencePageBytes {
					page.Done = false
					break
				}
				r.Version = strconv.FormatInt(revision, 10) + ":" + digest
				bytes += len(r.Raw)
				previous = r.ID
				page.Records = append(page.Records, r)
			}
			return withBackgroundStage("schema_unit_rows", rows.Err())
		})
	})
	if result != nil {
		if errors.Is(result, ErrEvidence) && s.inventory != nil {
			result = errors.Join(result, s.invalidateInventory(ctx, s.inventory.build))
		}
		return schemacatalog.RecordPage{}, result
	}
	return page, nil
}

func schemaPhysicalSourcePage(ctx context.Context, db *sql.DB, file *schemaFile, collection jsonprofile.Collection, start int64, limit int, source string, sourceArgs []any) (page schemacatalog.RecordPage, result error) {
	if db == nil || file == nil || start < 0 || limit < 1 || limit > schemacatalog.InferencePageRecords {
		return page, ErrEvidence
	}
	if start < file.unitEnd() {
		page, ok, err := schemaSmallPhysicalPage(ctx, db, file, collection, start, limit, source, sourceArgs)
		if err != nil || ok {
			return page, err
		}
	}
	return schemaHydratedPhysicalPage(ctx, db, file, collection, start, limit, source, sourceArgs)
}

// Read a contiguous window plus its lookahead without sorting payloads in the
// engine. CASE bounds the returned bytes even when a row is much wider than the
// others. Gaps and wide payloads use the ordered, byte-packed reader below.
func schemaSmallPhysicalPage(ctx context.Context, db *sql.DB, file *schemaFile, collection jsonprofile.Collection, start int64, limit int, source string, sourceArgs []any) (page schemacatalog.RecordPage, ok bool, resultErr error) {
	window := min(int64(limit)+1, file.unitEnd()-start)
	end := start + window
	maxRowBytes := int64(schemacatalog.InferencePageBytes) / (int64(limit) + 1)
	query := `SELECT r.file_row_number,r.record_id,r.revision,r.content_hash,octet_length(r.raw_bytes),
		CASE WHEN octet_length(r.raw_bytes)<=? THEN r.raw_bytes END FROM ` + source + ` r
		WHERE r.tenant_id=? AND r.collection_id=? AND NOT r.deleted AND r.file_row_number>=? AND r.file_row_number<? LIMIT ?`
	args := append([]any{maxRowBytes}, sourceArgs...)
	args = append(args, collection.TenantID, collection.CollectionID, start, end, window+1)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return page, false, withBackgroundStage("schema_unit_window_query", err)
	}
	defer func() { resultErr = errors.Join(resultErr, rows.Close()) }()
	ordered := make([]schemaPhysicalPageRow, window)
	seen := make([]bool, window)
	n := int64(0)
	for rows.Next() {
		var r schemaPhysicalPageRow
		if err = rows.Scan(&r.position, &r.id, &r.revision, &r.digest, &r.rawBytes, &r.raw); err != nil {
			return page, false, withBackgroundStage("schema_unit_window_scan", err)
		}
		if r.position < start || r.position >= end || seen[r.position-start] || r.rawBytes < 0 {
			return page, false, withBackgroundStage("schema_unit_order", ErrEvidence)
		}
		if r.rawBytes > maxRowBytes {
			return page, false, nil
		}
		if int64(len(r.raw)) != r.rawBytes {
			return page, false, withBackgroundStage("schema_unit_hydrate_evidence", ErrEvidence)
		}
		seen[r.position-start] = true
		ordered[r.position-start] = r
		n++
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return page, false, withBackgroundStage("schema_unit_rows", err)
	}
	if n != window {
		return page, false, nil
	}
	page.Done = n <= int64(limit)
	if page.Done && file.RangeEnd == 0 {
		// Ranged reads are already clipped by the source. A whole-file
		// tail may declare EOF only after checking the physical row count.
		if err = verifySourceUnitPopulation(ctx, db, file); err != nil {
			return schemacatalog.RecordPage{}, false, withBackgroundStage("schema_unit_population", err)
		}
	}
	for _, r := range ordered[:min(n, int64(limit))] {
		if _, err = (jsonprofile.RecordKey{Collection: collection, RecordID: r.id}).Encoding(); err != nil {
			return schemacatalog.RecordPage{}, false, withBackgroundStage("schema_unit_record_identity", err)
		}
		if r.revision < 1 {
			return schemacatalog.RecordPage{}, false, withBackgroundStage("schema_unit_revision", ErrEvidence)
		}
		if hashString(string(r.raw)) != r.digest {
			return schemacatalog.RecordPage{}, false, withBackgroundStage("schema_unit_content_hash", ErrEvidence)
		}
		page.Records = append(page.Records, schemacatalog.InferenceRecord{ID: r.id, Version: strconv.FormatInt(r.revision, 10) + ":" + r.digest, Raw: r.raw})
	}
	page.Cursor = "row:" + strconv.FormatInt(start+int64(len(page.Records)), 10)
	return page, true, nil
}

// Select only fixed-width metadata and payload length through TopN. Hydrate
// the selected positions without sorting wide raw bytes in the engine.
func schemaHydratedPhysicalPage(ctx context.Context, db *sql.DB, file *schemaFile, collection jsonprofile.Collection, start int64, limit int, source string, sourceArgs []any) (page schemacatalog.RecordPage, result error) {
	query := `SELECT r.file_row_number,r.record_id,r.revision,r.content_hash,octet_length(r.raw_bytes) FROM ` + source + ` r WHERE r.tenant_id=? AND r.collection_id=? AND NOT r.deleted AND r.file_row_number>=?`
	args := append(sourceArgs, collection.TenantID, collection.CollectionID, start)
	query += ` ORDER BY r.file_row_number LIMIT ?`
	args = append(args, limit+1)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return page, withBackgroundStage("schema_unit_query", err)
	}
	defer func() { result = errors.Join(result, rows.Close()) }()
	candidates := make([]schemaPhysicalPageRow, 0, limit+1)
	previous := start - 1
	for rows.Next() {
		var candidate schemaPhysicalPageRow
		if err = rows.Scan(&candidate.position, &candidate.id, &candidate.revision, &candidate.digest, &candidate.rawBytes); err != nil {
			return page, withBackgroundStage("schema_unit_scan", err)
		}
		if candidate.position < start || candidate.position <= previous || candidate.rawBytes < 0 {
			return page, withBackgroundStage("schema_unit_order", ErrEvidence)
		}
		if _, err = (jsonprofile.RecordKey{Collection: collection, RecordID: candidate.id}).Encoding(); err != nil {
			return page, withBackgroundStage("schema_unit_record_identity", err)
		}
		if candidate.revision < 1 {
			return page, withBackgroundStage("schema_unit_revision", ErrEvidence)
		}
		previous = candidate.position
		candidates = append(candidates, candidate)
	}
	if err = rows.Err(); err != nil {
		return page, withBackgroundStage("schema_unit_rows", err)
	}
	if err = rows.Close(); err != nil {
		return page, withBackgroundStage("schema_unit_rows", err)
	}

	selected, done, err := selectSchemaPhysicalPage(candidates, limit, schemacatalog.InferencePageBytes)
	if err != nil {
		return page, err
	}
	page.Done = done
	page.Cursor = "row:" + strconv.FormatInt(start, 10)
	if len(selected) == 0 {
		return page, nil
	}

	positions := make(map[int64]int, len(selected))
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(selected)), ",")
	hydrateArgs := make([]any, 0, len(selected)+1)
	hydrateArgs = append(hydrateArgs, file.Path)
	for i := range selected {
		positions[selected[i].position] = i
		hydrateArgs = append(hydrateArgs, selected[i].position)
	}
	hydrate := `SELECT r.file_row_number,r.raw_bytes FROM read_parquet(?,file_row_number=true) r WHERE r.file_row_number IN (` + placeholders + `)`
	payloads, err := db.QueryContext(ctx, hydrate, hydrateArgs...)
	if err != nil {
		return page, withBackgroundStage("schema_unit_hydrate_query", err)
	}
	seen := make([]bool, len(selected))
	for payloads.Next() {
		var position int64
		var raw []byte
		if err = payloads.Scan(&position, &raw); err != nil {
			payloads.Close()
			return page, withBackgroundStage("schema_unit_hydrate_scan", err)
		}
		index, ok := positions[position]
		if !ok || seen[index] || int64(len(raw)) != selected[index].rawBytes {
			payloads.Close()
			return page, withBackgroundStage("schema_unit_hydrate_evidence", ErrEvidence)
		}
		selected[index].raw = raw
		seen[index] = true
	}
	if err = errors.Join(payloads.Err(), payloads.Close()); err != nil {
		return page, withBackgroundStage("schema_unit_hydrate_rows", err)
	}
	for i, candidate := range selected {
		if !seen[i] || hashString(string(candidate.raw)) != candidate.digest {
			return page, withBackgroundStage("schema_unit_content_hash", ErrEvidence)
		}
		page.Records = append(page.Records, schemacatalog.InferenceRecord{
			ID: candidate.id, Version: strconv.FormatInt(candidate.revision, 10) + ":" + candidate.digest, Raw: candidate.raw,
		})
	}
	page.Cursor = "row:" + strconv.FormatInt(selected[len(selected)-1].position+1, 10)
	return page, nil
}

func selectSchemaPhysicalPage(candidates []schemaPhysicalPageRow, limit int, maxBytes int64) ([]schemaPhysicalPageRow, bool, error) {
	if limit < 1 || maxBytes < 1 {
		return nil, false, ErrEvidence
	}
	selected := make([]schemaPhysicalPageRow, 0, min(len(candidates), limit))
	var bytes int64
	done := true
	for _, candidate := range candidates {
		if candidate.rawBytes < 0 {
			return nil, false, ErrEvidence
		}
		if candidate.rawBytes > maxBytes {
			return nil, false, ErrQueryBudget
		}
		if len(selected) == limit || bytes+candidate.rawBytes > maxBytes {
			done = false
			break
		}
		bytes += candidate.rawBytes
		selected = append(selected, candidate)
	}
	return selected, done, nil
}

var _ schemacatalog.UnitSnapshot = (*schemaSnapshot)(nil)
