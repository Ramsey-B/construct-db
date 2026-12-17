package lakerecords

// Shared source-vector revisions used by every count execution profile.
// No legacy task/generation tables are required by this definition.
const countSummarySourceEpochDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_source_epochs (
 namespace TEXT NOT NULL,tenant TEXT NOT NULL,revision BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(namespace,tenant)
);
INSERT INTO lake_admission.count_summary_source_epochs(namespace,tenant)
SELECT DISTINCT namespace,tenant FROM lake_admission.collections ON CONFLICT DO NOTHING;
-- Digest is only an index hint; every lookup rechecks the full collection name.
-- Avoid B-tree key-size ceilings for long caller-supplied collection identifiers.
CREATE INDEX IF NOT EXISTS count_summary_source_collection_lookup ON lake_admission.collections(namespace,tenant,md5(collection));
CREATE OR REPLACE FUNCTION lake_admission.count_summary_source_epoch_work() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_doc jsonb; new_doc jsonb; item record;
BEGIN
 IF TG_OP='TRUNCATE' THEN
  UPDATE lake_admission.count_summary_source_epochs SET revision=revision+1;
  RETURN NULL;
 END IF;
 IF TG_OP<>'INSERT' THEN old_doc=to_jsonb(OLD); END IF;
 IF TG_OP<>'DELETE' THEN new_doc=to_jsonb(NEW); END IF;
 -- Only fields that occur in the count-summary source contract participate.
 IF TG_OP='UPDATE' AND ROW(OLD.namespace,OLD.scope,OLD.coverage_status,OLD.source_table_uuid,OLD.source_snapshot,OLD.schema_snapshot_id,
 OLD.expected_records,OLD.indexed_records,OLD.extraction_version,OLD.normalization_version,OLD.digest_key_id,OLD.derived_table_uuid,OLD.derived_content_revision,CASE WHEN OLD.derived_content_revision IS NULL THEN OLD.derived_snapshot END)
 IS NOT DISTINCT FROM ROW(NEW.namespace,NEW.scope,NEW.coverage_status,NEW.source_table_uuid,NEW.source_snapshot,NEW.schema_snapshot_id,
 NEW.expected_records,NEW.indexed_records,NEW.extraction_version,NEW.normalization_version,NEW.digest_key_id,NEW.derived_table_uuid,NEW.derived_content_revision,CASE WHEN NEW.derived_content_revision IS NULL THEN NEW.derived_snapshot END) THEN RETURN NEW; END IF;
 FOR item IN
  SELECT DISTINCT c.namespace,c.tenant FROM (VALUES(old_doc),(new_doc)) d(doc)
  JOIN lake_admission.collections c ON c.namespace=d.doc->>'namespace' AND c.scope=d.doc->>'scope'
  WHERE d.doc->>'coverage_status'='complete' AND d.doc->>'derived_table_uuid' IS NOT NULL AND d.doc->>'derived_snapshot' IS NOT NULL
  ORDER BY c.namespace,c.tenant
 LOOP
  INSERT INTO lake_admission.count_summary_source_epochs(namespace,tenant,revision) VALUES(item.namespace,item.tenant,1)
  ON CONFLICT(namespace,tenant) DO UPDATE SET revision=lake_admission.count_summary_source_epochs.revision+1;
 END LOOP;
 RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION lake_admission.count_summary_source_epoch_collection() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_doc jsonb; new_doc jsonb; item record;
BEGIN
 IF TG_OP='TRUNCATE' THEN UPDATE lake_admission.count_summary_source_epochs SET revision=revision+1; RETURN NULL; END IF;
 IF TG_OP<>'INSERT' THEN old_doc=to_jsonb(OLD); END IF;
 IF TG_OP<>'DELETE' THEN new_doc=to_jsonb(NEW); END IF;
 IF TG_OP='UPDATE' AND ROW(OLD.namespace,OLD.scope,OLD.tenant,OLD.collection) IS NOT DISTINCT FROM ROW(NEW.namespace,NEW.scope,NEW.tenant,NEW.collection) THEN RETURN NEW; END IF;
 FOR item IN
  SELECT DISTINCT d.doc->>'namespace' AS namespace,d.doc->>'tenant' AS tenant FROM (VALUES(old_doc),(new_doc)) d(doc)
  JOIN lake_admission.field_value_work w ON w.namespace=d.doc->>'namespace' AND w.scope=d.doc->>'scope'
  WHERE w.coverage_status='complete' AND w.derived_table_uuid IS NOT NULL AND w.derived_snapshot IS NOT NULL
  ORDER BY namespace,tenant
 LOOP
  INSERT INTO lake_admission.count_summary_source_epochs(namespace,tenant,revision) VALUES(item.namespace,item.tenant,1)
  ON CONFLICT(namespace,tenant) DO UPDATE SET revision=lake_admission.count_summary_source_epochs.revision+1;
 END LOOP;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF; RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS count_summary_source_epoch_work ON lake_admission.field_value_work;
CREATE TRIGGER count_summary_source_epoch_work AFTER INSERT OR UPDATE OR DELETE ON lake_admission.field_value_work
FOR EACH ROW EXECUTE FUNCTION lake_admission.count_summary_source_epoch_work();
DROP TRIGGER IF EXISTS count_summary_source_epoch_work_truncate ON lake_admission.field_value_work;
CREATE TRIGGER count_summary_source_epoch_work_truncate AFTER TRUNCATE ON lake_admission.field_value_work
FOR EACH STATEMENT EXECUTE FUNCTION lake_admission.count_summary_source_epoch_work();
DROP TRIGGER IF EXISTS count_summary_source_epoch_collection ON lake_admission.collections;
-- BEFORE INSERT also runs for ON CONFLICT DO NOTHING. Normal admission uses
-- that no-op insert before locking the collection, so a BEFORE trigger would
-- acquire the tenant epoch first and deadlock against a publisher holding the
-- collection before advancing that epoch. Notify only committed row changes.
-- DELETE stays BEFORE so it can still inspect the old field-value ownership.
CREATE TRIGGER count_summary_source_epoch_collection BEFORE DELETE ON lake_admission.collections
FOR EACH ROW EXECUTE FUNCTION lake_admission.count_summary_source_epoch_collection();
DROP TRIGGER IF EXISTS count_summary_source_epoch_collection_changed ON lake_admission.collections;
CREATE TRIGGER count_summary_source_epoch_collection_changed AFTER INSERT OR UPDATE ON lake_admission.collections
FOR EACH ROW EXECUTE FUNCTION lake_admission.count_summary_source_epoch_collection();
DROP TRIGGER IF EXISTS count_summary_source_epoch_collection_truncate ON lake_admission.collections;
CREATE TRIGGER count_summary_source_epoch_collection_truncate AFTER TRUNCATE ON lake_admission.collections
FOR EACH STATEMENT EXECUTE FUNCTION lake_admission.count_summary_source_epoch_collection();
`
