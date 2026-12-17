package records

import "context"

// Array work is charged across the explicit scope BEFORE predicates/pruning.
// Use a verified private archive copy, plus pending/staged overlay rows. The
// normal execution route can still prune independently after this admission.
func (s *Store) estimateArchiveArrayWork(ctx context.Context, fields []Field, v *Validation) (int64, error) {
	preflight := Validation{Plan: v.Plan, EstimatedScanBytes: v.EstimatedScanBytes}
	// No predicate evidence => no optimizer pruning in this independent file set.
	if err := s.resolveParquetRead(ctx, &preflight); err != nil {
		return 0, err
	}
	// Three conservative whole-file passes: stage, verify, and length scan.
	// Include normal execution's reserved bytes before accessing any archive.
	if preflight.EstimatedArchiveBytes > (v.Plan.Limits.MaxScanBytes-v.EstimatedScanBytes)/3 {
		return 0, problem("budget_exceeded", "array preflight plus execution exceed max_scan_bytes")
	}
	v.EstimatedPreflightBytes = 3 * preflight.EstimatedArchiveBytes
	v.PreflightParquetFiles = len(preflight.read.files)
	v.EstimatedScanBytes += v.EstimatedPreflightBytes
	var prefix string
	c := compiler{}
	pointers := preflight.read.pointers(&c)
	if len(preflight.read.files) == 0 {
		prefix = `WITH preflight_heads AS (SELECT tenant_id,record_id,revision,overlay_data AS data,metadata,deleted FROM (` + pointers + `) pointers) `
	} else {
		var ids []string
		for _, f := range preflight.read.files {
			ids = append(ids, f.id)
		}
		defer s.clearWorkerArchives()
		if err := s.stageWorkerArchives(ctx, ids); err != nil {
			return 0, err
		}
		prefix = `WITH preflight_pointers AS (` + pointers + `), preflight_heads AS (
 SELECT e.tenant_id,e.record_id,e.revision,e.metadata,e.deleted,
 CASE WHEN e.archive_file IS NULL THEN e.overlay_data ELSE a.data END AS data
 FROM preflight_pointers e LEFT JOIN worker_archive_rows a ON a.tenant_id=e.tenant_id AND a.record_id=e.record_id AND a.revision=e.revision AND a.filename=e.archive_file) `
	}
	return s.estimateArrayWorkWithPrefix(ctx, fields, prefix, " FROM preflight_heads h", "TRUE", c.args)
}
