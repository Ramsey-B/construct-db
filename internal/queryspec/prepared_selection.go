package queryspec

import (
	"reflect"
	"sort"
	"unicode/utf8"
)

// SelectedArtifactFile is host-owned directory evidence, never a logical-plan
// field. IDs retain their association with exactly one immutable file.
type SelectedArtifactFile struct {
	Location string
	IDs      []string
}

// PreparedFileSelection binds a proven directory lookup to its publication and
// exact candidate IDs. Neither JSON nor a retained cursor can convey authority.
// The host must protect the publication through remote execution. Missing IDs
// may be proven gaps; this constructor validates shape, not directory truth.
type PreparedFileSelection struct {
	publication PreparedPublication
	ids         []string
	files       []SelectedArtifactFile
}

func NewPreparedFileSelection(pub *PreparedPublication, ids []string, files []SelectedArtifactFile) (*PreparedFileSelection, error) {
	if pub == nil || pub.tenant == "" || ids == nil || len(files) > MaxSelectionRecords {
		return nil, ErrPlan
	}
	selection, err := newSelectionIDs(pub.tenant, pub.collection, pub.artifact.TableUUID, pub.artifact.SnapshotID, ids)
	if err != nil {
		return nil, err
	}
	out := &PreparedFileSelection{publication: *pub, ids: selection.ids}
	allowed, seen, paths := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, id := range selection.ids {
		allowed[id] = true
	}
	for _, f := range files {
		if f.Location == "" || len(f.Location) > 8192 || !utf8.ValidString(f.Location) || paths[f.Location] {
			return nil, ErrPlan
		}
		paths[f.Location] = true
		for _, id := range f.IDs {
			if !allowed[id] || seen[id] {
				return nil, ErrPlan
			}
			seen[id] = true
		}
		if len(f.IDs) == 0 {
			continue // Empty/gap selections need no Iceberg file for schema binding.
		}
		copy := SelectedArtifactFile{Location: f.Location, IDs: append([]string{}, f.IDs...)}
		sort.Strings(copy.IDs)
		out.files = append(out.files, copy)
	}
	sort.Slice(out.files, func(i, j int) bool { return out.files[i].Location < out.files[j].Location })
	return out, nil
}

func (s *PreparedFileSelection) Files(a ScalarArtifact, tenant, collection string, ids []string) ([]SelectedArtifactFile, bool) {
	if s == nil || ids == nil || !s.publication.Covers(a, tenant, collection) || !reflect.DeepEqual(s.ids, ids) {
		return nil, false
	}
	out := make([]SelectedArtifactFile, len(s.files))
	for i, f := range s.files {
		out[i] = SelectedArtifactFile{Location: f.Location, IDs: append([]string{}, f.IDs...)}
	}
	return out, true
}
