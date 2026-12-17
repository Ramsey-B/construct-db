package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type inventoryManifest struct {
	Path     string
	Bytes    int64
	Sequence int64
	Spec     int
}

// Metadata reads and control commits are separate: no transaction/collection lock
// spans bucket IO. Only complete inventory roots can be returned to range inference.
func (s *schemaSnapshot) PrepareUnitInventory(ctx context.Context, limits jsonprofile.Limits, omitEmpty func(schemacatalog.SourceUnit) (bool, error)) (inventory schemacatalog.UnitInventory, supported bool, resultErr error) {
	defer func() { resultErr = withBackgroundStage("schema_inventory_prepare", resultErr) }()
	if err := s.pruneInventory(ctx); err != nil {
		return nil, true, err
	}
	b, err := s.beginInventory(ctx, limits)
	if err != nil {
		return nil, true, err
	}
	if b.State.Phase != "ready" && b.State.Phase != "fallback" {
		err = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, snap TableSnapshot) error {
			for step := 0; step < schemacatalog.RangeStepsPerTurn; {
				state, puts, steps, e := inventoryStepBatch(b, schemacatalog.RangeStepsPerTurn-step, func(next nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
					return s.advanceInventory(ctx, db, snap, next, omitEmpty)
				})
				step += steps
				if errors.Is(e, errUnitFallback) {
					state = b.State
					state.Phase = "fallback"
					puts = nil
					e = nil
				}
				if e != nil {
					return e
				}
				b, e = s.saveInventory(ctx, b, state, puts)
				if e != nil {
					return e
				}
				if b.State.Phase == "ready" || b.State.Phase == "fallback" {
					return nil
				}
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, ErrEvidence) {
				err = errors.Join(err, s.invalidateInventory(ctx, b))
			}
			return nil, true, err
		}
	}
	if b.State.Phase == "fallback" {
		return nil, false, nil
	}
	if b.State.Phase != "ready" {
		return nil, true, schemacatalog.ErrPending
	}
	i := &nativeUnitInventory{snap: s, build: b}
	if i.Count() <= schemaMetadataPageEntries {
		rows, e := s.inventoryRows(ctx, b, "unit", "", "", schemaMetadataPageEntries)
		if e != nil {
			return nil, true, e
		}
		if len(rows) != i.Count() {
			return nil, true, errors.Join(ErrEvidence, s.invalidateInventory(ctx, b))
		}
		for n, r := range rows {
			if r.Ordinal != n+1 {
				return nil, true, errors.Join(ErrEvidence, s.invalidateInventory(ctx, b))
			}
		}
		i.small = rows
	}
	s.inventory = i
	return i, true, nil
}

// Entry discovery reads committed manifests, not its newly produced entry rows;
// unit sealing reads committed entry/link rows, not its newly produced unit rows.
// Consecutive steps within either phase can share one atomic checkpoint. Never
// batch across phases: later phases can depend on rows produced by earlier ones.
// A crash before the CAS merely repeats this bounded work; no partial root escapes.
func inventoryStepBatch(b nativeInventoryBuild, budget int, advance func(nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error)) (nativeInventoryState, []nativeInventoryRow, int, error) {
	if budget < 1 || budget > schemacatalog.RangeStepsPerTurn {
		return b.State, nil, 0, ErrQueryBudget
	}
	var puts []nativeInventoryRow
	for step := 1; step <= budget; step++ {
		previous := b.State.Phase
		st, rows, err := advance(b)
		if err != nil {
			return b.State, nil, step, err
		}
		if len(puts)+len(rows) > schemaMetadataPageEntries {
			if step == 1 {
				return b.State, nil, step, ErrQueryBudget
			}
			// The next page was read but not committed. Resume from the last
			// accepted cursor; never drop entries or publish a partial page.
			// Count that read against the turn budget even though its cursor
			// will be revisited. Each turn still performs at most 16 advances.
			return b.State, puts, step, nil
		}
		puts = append(puts, rows...)
		b.State = st
		if (previous != "units" && previous != "entries") || st.Phase != previous || step == budget || len(puts) == schemaMetadataPageEntries {
			return st, puts, step, nil
		}
	}
	return b.State, nil, 0, ErrQueryBudget
}

func (s *schemaSnapshot) advanceInventory(ctx context.Context, db *sql.DB, snap TableSnapshot, b nativeInventoryBuild, omitEmpty func(schemacatalog.SourceUnit) (bool, error)) (nativeInventoryState, []nativeInventoryRow, error) {
	return advancePhysicalInventory(ctx, db, snap, b, s, omitEmpty)
}

// Share snapshot/delete semantics, not job ownership. Count-summary inventory
// has its own durable rows and source guards; it must never replace schema heads.
type physicalInventoryReader interface {
	inventoryRows(context.Context, nativeInventoryBuild, string, string, string, int) ([]nativeInventoryRow, error)
	inventoryValue(context.Context, nativeInventoryBuild, string, string, any) error
	manifestListPage(context.Context, *sql.DB, TableSnapshot, string, string) (schemaMetadataPage[inventoryManifest], error)
	manifestEntriesPage(context.Context, *sql.DB, TableSnapshot, string, string) (schemaMetadataPage[schemaManifestEntry], error)
	deleteTargetsPage(context.Context, *sql.DB, TableSnapshot, string, string) (schemaMetadataPage[schemaDeleteTarget], error)
}

func (s *schemaSnapshot) manifestListPage(ctx context.Context, db *sql.DB, snap TableSnapshot, path, after string) (schemaMetadataPage[inventoryManifest], error) {
	return readManifestListPage(ctx, db, snap, path, after)
}

func advancePhysicalInventory(ctx context.Context, db *sql.DB, snap TableSnapshot, b nativeInventoryBuild, s physicalInventoryReader, omitEmpty func(schemacatalog.SourceUnit) (bool, error)) (nativeInventoryState, []nativeInventoryRow, error) {
	st := b.State
	var puts []nativeInventoryRow
	put := func(kind, key, parent string, v any) error {
		r, e := inventoryRow(kind, key, parent, v)
		if e == nil {
			puts = append(puts, r)
		}
		return e
	}
	switch st.Phase {
	case "metadata":
		if snap.SnapshotID == 0 {
			st.Phase = "ready"
			return st, nil, nil
		}
		var raw []byte
		if e := db.QueryRowContext(ctx, `SELECT CASE WHEN octet_length(content)<=8388608 THEN content END FROM read_blob(?)`, snap.MetadataLocation).Scan(&raw); e != nil {
			return st, nil, e
		}
		decoded, e := retentionMetadataJSON(raw, 8<<20)
		if e != nil {
			return st, nil, e
		}
		var m retentionMetadata
		if json.Unmarshal(decoded, &m) != nil || m.Version != 2 || m.UUID != snap.TableUUID {
			return st, nil, ErrEvidence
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
			return st, nil, ErrEvidence
		}
		st.Allowed = map[int]int{}
		for _, spec := range layout.Specs {
			if len(spec.Fields) == 0 {
				st.Allowed[spec.ID] = 0
			} else if len(spec.Fields) == 1 && strings.HasPrefix(spec.Fields[0].Transform, "bucket[") {
				st.Allowed[spec.ID] = 1
			}
		}
		for _, v := range m.Snapshots {
			if v.ID == snap.SnapshotID {
				if st.List != "" {
					return st, nil, ErrEvidence
				}
				st.List = v.ManifestList
			}
		}
		if !retentionAvroPath(snap.MetadataLocation, st.List) {
			return st, nil, ErrEvidence
		}
		st.Phase = "manifests"
	case "manifests":
		page, e := s.manifestListPage(ctx, db, snap, st.List, st.After)
		if e != nil {
			return st, nil, e
		}
		for _, mf := range page.Entries {
			if !retentionAvroPath(snap.MetadataLocation, mf.Path) || mf.Bytes < 1 || mf.Sequence < 0 {
				return st, nil, ErrEvidence
			}
			if _, ok := st.Allowed[mf.Spec]; !ok {
				return st, nil, errUnitFallback
			}
			if e = put("manifest", hashString(mf.Path), "", mf); e != nil {
				return st, nil, e
			}
			st.Manifests++
		}
		st.After = page.Next
		if page.Done {
			st.Phase = "entries"
			st.After = ""
		}
	case "entries":
		mfs, e := s.inventoryRows(ctx, b, "manifest", st.After, "", 1)
		if e != nil {
			return st, nil, e
		}
		if len(mfs) == 0 {
			if st.ManifestsDone != st.Manifests {
				return st, nil, ErrEvidence
			}
			st.Phase = "deletes"
			st.After = ""
			return st, nil, nil
		}
		var mf inventoryManifest
		if json.Unmarshal(mfs[0].Value, &mf) != nil {
			return st, nil, ErrEvidence
		}
		page, e := s.manifestEntriesPage(ctx, db, snap, mf.Path, st.EntryAfter)
		if e != nil {
			return st, nil, e
		}
		for _, entry := range page.Entries {
			if entry.Status < 0 || entry.Status > 2 || entry.Content < 0 || entry.Content > 2 || entry.Records < 0 || entry.Bytes < 1 {
				return st, nil, ErrEvidence
			}
			if entry.Status == 2 {
				continue
			}
			if !strings.EqualFold(entry.Format, "parquet") || entry.Content == 2 {
				return st, nil, errUnitFallback
			}
			var part map[string]*int32
			if st.Allowed[mf.Spec] == 0 {
				part = map[string]*int32{}
			} else if json.Unmarshal([]byte(entry.Partition), &part) != nil || len(part) != st.Allowed[mf.Spec] {
				return st, nil, errUnitFallback
			}
			canonical, _ := json.Marshal(part)
			file := schemaFile{Path: entry.Path, Spec: mf.Spec, Partition: string(canonical), Records: entry.Records, Bytes: entry.Bytes}
			if entry.Sequence.Valid {
				file.Sequence = entry.Sequence.Int64
			} else if entry.Status == 1 {
				file.Sequence = mf.Sequence
			} else {
				return st, nil, errUnitFallback
			}
			if file.Sequence < 0 || file.Sequence > mf.Sequence {
				return st, nil, ErrEvidence
			}
			// Both kinds share the same key namespace, so duplicate live paths
			// cannot masquerade as a different content type in another manifest.
			kind := "file"
			if entry.Content == 1 {
				kind = "delete"
				st.Deletes++
			} else {
				st.Files++
			}
			v := inventoryFile{File: file, Kind: kind}
			if e = put("entry", hashString(file.Path), kind, v); e != nil {
				return st, nil, e
			}
		}
		st.EntryAfter = page.Next
		if page.Done {
			st.ManifestsDone++
			st.After = mfs[0].Key
			st.EntryAfter = ""
		}
	case "deletes":
		items, e := s.inventoryRows(ctx, b, "entry", st.After, "delete", 1)
		if e != nil {
			return st, nil, e
		}
		if len(items) == 0 {
			if st.DeletesDone != st.Deletes {
				return st, nil, ErrEvidence
			}
			st.Phase = "units"
			st.After = ""
			return st, nil, nil
		}
		var v inventoryFile
		if json.Unmarshal(items[0].Value, &v) != nil {
			return st, nil, ErrEvidence
		}
		del := v.File
		page, e := s.deleteTargetsPage(ctx, db, snap, del.Path, st.EntryAfter)
		if e != nil {
			return st, nil, e
		}
		for _, target := range page.Entries {
			if target.Rows < 1 || target.Rows != target.Nonnull || target.Low < 0 || target.High < target.Low || target.Rows > del.Records-st.SeenRows {
				return st, nil, ErrEvidence
			}
			st.SeenRows += target.Rows
			var data inventoryFile
			e = s.inventoryValue(ctx, b, "entry", hashString(target.Path), &data)
			if errors.Is(e, sql.ErrNoRows) {
				continue
			}
			if e != nil {
				return st, nil, e
			}
			if data.Kind != "file" || data.File.Path != target.Path {
				return st, nil, ErrEvidence
			}
			if positionDeleteApplies(&data.File, &del) {
				if target.High >= data.File.Records {
					return st, nil, ErrEvidence
				}
				var link any = del.Path
				if st.SchemaRanges && data.File.Records > schemaSourceRangeRows {
					link = schemaRangeDelete{Path: del.Path, Low: target.Low, High: target.High}
				}
				if e = put("link", hashString(target.Path+"\x00"+del.Path), hashString(target.Path), link); e != nil {
					return st, nil, e
				}
				st.Links++
			}
		}
		st.EntryAfter = page.Next
		if page.Done {
			if st.SeenRows != del.Records {
				return st, nil, ErrEvidence
			}
			st.After = items[0].Key
			st.EntryAfter = ""
			st.SeenRows = 0
			st.DeletesDone++
		}
	case "units":
		items, e := s.inventoryRows(ctx, b, "entry", st.After, "file", 1)
		if e != nil {
			return st, nil, e
		}
		if len(items) == 0 {
			if st.FilesDone != st.Files || st.LinksDone != st.Links {
				return st, nil, ErrEvidence
			}
			st.Phase = "ready"
			return st, nil, nil
		}
		var v inventoryFile
		if json.Unmarshal(items[0].Value, &v) != nil {
			return st, nil, ErrEvidence
		}
		file := v.File
		if st.SchemaRanges && file.Records > schemaSourceRangeRows {
			file.RangeStart = st.UnitStart
			file.RangeEnd = file.RangeStart + min(schemaSourceRangeRows, file.Records-file.RangeStart)
		}
		if !file.validSchemaRange() {
			return st, nil, ErrEvidence
		}
		if st.UnitHash == "" {
			st.UnitHash = nativeUnitSeed(snap, file)
		}
		links, e := s.inventoryRows(ctx, b, "link", st.EntryAfter, items[0].Key, 128)
		if e != nil {
			return st, nil, e
		}
		for _, link := range links {
			path, applies, err := sourceUnitDeleteLink(snap, file, link)
			if err != nil {
				return st, nil, err
			}
			if applies {
				st.UnitHash = sourceUnitWithDelete(st.UnitHash, path)
			}
			st.EntryAfter = link.Key
			if file.RangeStart == 0 {
				st.LinksDone++
			}
		}
		if len(links) == 128 {
			return st, nil, nil
		}
		file.Unit = schemacatalog.SourceUnit{ID: file.unitID(), Version: st.UnitHash, MaxRecords: file.unitEnd() - file.RangeStart, MaxBytes: file.Bytes}
		empty := false
		if omitEmpty != nil {
			empty, e = omitEmpty(file.Unit)
			if e != nil {
				return st, nil, e
			}
		}
		if !empty {
			st.Prefix, e = schemacatalog.ExtendUnitPrefix(st.Prefix, st.LastID, file.Unit)
			if e != nil {
				return st, nil, e
			}
			st.Count++
			st.LastID = file.Unit.ID
			r, e := inventoryRow("unit", file.Unit.ID, "", file)
			if e != nil {
				return st, nil, e
			}
			r.Ordinal = st.Count
			r.Prefix = st.Prefix
			puts = append(puts, r)
		}
		st.EntryAfter = ""
		st.UnitHash = ""
		if file.unitEnd() < file.Records {
			st.UnitStart = file.RangeEnd
		} else {
			st.After = items[0].Key
			st.UnitStart = 0
			st.FilesDone++
		}
	default:
		return st, nil, ErrEvidence
	}
	return st, puts, nil
}

type inventoryFile struct {
	File schemaFile
	Kind string
}

func nativeUnitSeed(snap TableSnapshot, file schemaFile) string {
	wire, _ := json.Marshal([]any{"native-unit-v3", snap.TableUUID, file.Path, file.Sequence, file.Spec, file.Partition, file.Records, file.Bytes})
	if file.RangeEnd != 0 {
		return hashString(fmt.Sprintf("schema-row-range-v1:%s:%d:%d", wire, file.RangeStart, file.RangeEnd))
	}
	return hashString(string(wire))
}

type nativeUnitInventory struct {
	snap  *schemaSnapshot
	build nativeInventoryBuild
	small []nativeInventoryRow // immutable, at most one metadata page
}

func (i *nativeUnitInventory) Count() int     { return i.build.State.Count }
func (i *nativeUnitInventory) Digest() string { return i.build.State.Prefix }
func (i *nativeUnitInventory) row(ctx context.Context, n int) (nativeInventoryRow, error) {
	if n < 1 || n > i.Count() {
		return nativeInventoryRow{}, ErrEvidence
	}
	if i.small != nil {
		return i.small[n-1], nil
	}
	r := nativeInventoryRow{Kind: "unit", Ordinal: n}
	var sum string
	err := i.snap.reader.admission.control.QueryRowContext(ctx, `SELECT key,parent,prefix,value,checksum FROM lake_admission.schema_inventory_rows WHERE build=$1 AND kind='unit' AND ordinal=$2`, i.build.ID, n).Scan(&r.Key, &r.Parent, &r.Prefix, &r.Value, &sum)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return r, errors.Join(ErrEvidence, i.snap.invalidateInventory(ctx, i.build))
		}
		return r, err
	}
	if r.checksum(i.build.ID) != sum {
		return r, errors.Join(ErrEvidence, i.snap.invalidateInventory(ctx, i.build))
	}
	return r, nil
}
func (i *nativeUnitInventory) Unit(ctx context.Context, n int) (unit schemacatalog.SourceUnit, resultErr error) {
	defer func() { resultErr = withBackgroundStage("schema_inventory_unit", resultErr) }()
	r, e := i.row(ctx, n+1)
	if e != nil {
		return schemacatalog.SourceUnit{}, e
	}
	var f schemaFile
	if json.Unmarshal(r.Value, &f) != nil || f.Unit.ID != r.Key {
		return schemacatalog.SourceUnit{}, ErrEvidence
	}
	return f.Unit, nil
}
func (i *nativeUnitInventory) Prefix(ctx context.Context, n int) (prefix string, resultErr error) {
	defer func() { resultErr = withBackgroundStage("schema_inventory_prefix", resultErr) }()
	if n == 0 {
		return schemacatalog.InitialUnitPrefix(), nil
	}
	r, e := i.row(ctx, n)
	return r.Prefix, e
}

var _ schemacatalog.PagedUnitSnapshot = (*schemaSnapshot)(nil)
