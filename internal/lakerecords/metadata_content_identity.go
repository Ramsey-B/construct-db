package lakerecords

// Seed a new producer identity only from already published, complete coverage.
// Old descriptors are NOT relabelled. Coalesce one rebuild in the existing queues
// and let the ordinary bounded workers replace them. The count epoch trigger
// observes the null->revision transition, fencing old paged admissions too.
// This runs inside the admission-definition migration transaction, after queues
// and epoch triggers exist. Subsequent startups do not repeat seeded work.
const metadataContentIdentityDDL = `
WITH seeded AS (
 UPDATE lake_admission.field_value_work SET derived_content_revision=derived_snapshot
 WHERE coverage_status='complete' AND derived_snapshot IS NOT NULL AND derived_content_revision IS NULL
 RETURNING namespace,scope
), tenants AS (
 SELECT DISTINCT c.namespace,c.tenant FROM seeded s JOIN lake_admission.collections c USING(namespace,scope)
)
INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant)
SELECT namespace,tenant FROM tenants
ON CONFLICT(namespace,tenant) DO UPDATE SET
 requested=lake_admission.count_summary_projection_work.requested+1,
 ready_at=LEAST(lake_admission.count_summary_projection_work.ready_at,clock_timestamp());
-- Legacy membership descriptors cannot prove content equivalence. Queue a fresh
-- projection even when the prior snapshot-only job had already completed.
UPDATE lake_admission.membership_projection_work w SET requested=w.requested+1,
 ready_at=LEAST(w.ready_at,clock_timestamp())
FROM lake_admission.membership_projections p
WHERE w.namespace=p.namespace AND w.tenant=p.tenant AND w.requested=w.completed
AND EXISTS(SELECT 1 FROM jsonb_array_elements(p.sources) s WHERE COALESCE(s->>'content_revision','')='');
`
