-- Qualification only. Registered fp_* namespaces in the disposable catalog.
-- This is an application commit guard, not an Iceberg metadata implementation.
CREATE TABLE IF NOT EXISTS qualification.file_domains (
 namespace TEXT PRIMARY KEY CHECK (namespace ~ '^fp_[0-9]+$'),
 epoch BIGINT NOT NULL CHECK (epoch > 0),
 active_op TEXT,
 published_op TEXT,
 raw_snapshot BIGINT,
 items_snapshot BIGINT,
 raw_location TEXT NOT NULL,
 items_location TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS qualification.file_intents (
 namespace TEXT NOT NULL REFERENCES qualification.file_domains,
 operation TEXT NOT NULL,
 stage TEXT NOT NULL CHECK (stage IN ('raw','items')),
 epoch BIGINT NOT NULL,
 base TEXT NOT NULL,
 digest TEXT NOT NULL CHECK (length(digest)=64),
 PRIMARY KEY(namespace,operation,stage)
);
CREATE TABLE IF NOT EXISTS qualification.file_receipts (
 namespace TEXT NOT NULL,
 operation TEXT NOT NULL,
 stage TEXT NOT NULL,
 epoch BIGINT NOT NULL,
 digest TEXT NOT NULL,
 base TEXT NOT NULL,
 metadata_location TEXT NOT NULL,
 PRIMARY KEY(namespace,operation,stage),
 FOREIGN KEY(namespace,operation,stage) REFERENCES qualification.file_intents
);
ALTER TABLE qualification.file_intents ADD COLUMN IF NOT EXISTS closed BOOLEAN NOT NULL DEFAULT false;
-- Opt-in physical slice directory. Prefix nodes are immutable; future splits
-- retire a parent and add children at a new version, never overwrite history.
CREATE TABLE IF NOT EXISTS qualification.file_routing_domains (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_domains,
 version BIGINT NOT NULL CHECK(version>0)
);
CREATE TABLE IF NOT EXISTS qualification.file_routes (
 namespace TEXT NOT NULL REFERENCES qualification.file_routing_domains,
 tenant TEXT NOT NULL, prefix TEXT NOT NULL CHECK(prefix ~ '^[0-9a-f]{0,64}$'),
 slice TEXT NOT NULL, born BIGINT NOT NULL CHECK(born>0), retired BIGINT,
 PRIMARY KEY(namespace,tenant,prefix), UNIQUE(namespace,slice),
 CHECK(retired IS NULL OR retired>born)
);
CREATE TABLE IF NOT EXISTS qualification.file_route_intents (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, version BIGINT NOT NULL,
 PRIMARY KEY(namespace,operation),
 FOREIGN KEY(namespace) REFERENCES qualification.file_routing_domains
);
CREATE INDEX IF NOT EXISTS file_open_intents ON qualification.file_intents(namespace,operation,stage) WHERE NOT closed;
CREATE OR REPLACE FUNCTION qualification.file_catalog_guard() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
DECLARE owner_epoch BIGINT; active TEXT; intent qualification.file_intents%ROWTYPE;
 route_version BIGINT; intent_version BIGINT;
 authority_generation BIGINT; admitted_generation BIGINT; admitted_digest TEXT;
BEGIN
 IF OLD.catalog_name <> 'distributed' THEN
   IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
 END IF;
 -- This lock and the catalog pointer update are in the SAME transaction.
 -- Takeover locks this same row: after it returns an old epoch cannot commit.
 SELECT epoch,active_op INTO owner_epoch,active FROM qualification.file_domains
 WHERE namespace=OLD.table_namespace FOR UPDATE;
 IF NOT FOUND THEN
   IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
 END IF;
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'fileplane: guarded table deletion'; END IF;
 IF NEW.catalog_name IS DISTINCT FROM OLD.catalog_name OR
    NEW.table_namespace IS DISTINCT FROM OLD.table_namespace OR
    NEW.table_name IS DISTINCT FROM OLD.table_name THEN
   RAISE EXCEPTION 'fileplane: table identity changed';
 END IF;
 SELECT * INTO intent FROM qualification.file_intents
 WHERE namespace=OLD.table_namespace AND stage=OLD.table_name
 AND operation=current_setting('fileplane.operation',true);
 IF NOT FOUND OR intent.closed OR owner_epoch::TEXT IS DISTINCT FROM current_setting('fileplane.epoch',true)
 OR (active IS NOT NULL AND active IS DISTINCT FROM intent.operation)
 OR intent.epoch <> owner_epoch
 OR intent.digest IS DISTINCT FROM current_setting('fileplane.digest',true)
 OR intent.base IS DISTINCT FROM OLD.metadata_location
 OR NEW.previous_metadata_location IS DISTINCT FROM OLD.metadata_location
 OR NEW.metadata_location IS NOT DISTINCT FROM OLD.metadata_location THEN
   RAISE EXCEPTION 'fileplane: stale epoch, base, or operation binding';
 END IF;
 SELECT version INTO route_version FROM qualification.file_routing_domains WHERE namespace=OLD.table_namespace;
 IF FOUND THEN
   SELECT version INTO intent_version FROM qualification.file_route_intents
   WHERE namespace=OLD.table_namespace AND operation=intent.operation;
   IF NOT FOUND OR intent_version IS DISTINCT FROM route_version THEN
     RAISE EXCEPTION 'fileplane: stale or missing route version';
   END IF;
 END IF;
 -- Metadata-only writes can advance logical authority without changing either
 -- Iceberg base. Fence already-prepared collection writers at the actual commit.
 SELECT generation INTO authority_generation FROM qualification.file_collection_authority
 WHERE namespace=OLD.table_namespace;
 IF FOUND THEN
   SELECT base_generation,digest INTO admitted_generation,admitted_digest
   FROM qualification.file_collection_admissions
   WHERE namespace=OLD.table_namespace AND operation=intent.operation;
   IF FOUND AND (admitted_generation IS DISTINCT FROM authority_generation OR admitted_digest IS DISTINCT FROM intent.digest) THEN
     RAISE EXCEPTION 'fileplane: stale collection admission generation';
   END IF;
 END IF;
 -- Uniqueness prevents another metadata commit for the same logical stage.
 INSERT INTO qualification.file_receipts VALUES
 (intent.namespace,intent.operation,intent.stage,owner_epoch,intent.digest,
  intent.base,NEW.metadata_location);
 UPDATE qualification.file_domains SET active_op=intent.operation WHERE namespace=intent.namespace;
 RETURN NEW;
END $$;
-- Serialized bootstrap is used by this test suite; do not replace other triggers.
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_trigger
 WHERE tgrelid='public.iceberg_tables'::regclass AND tgname='fileplane_commit_guard') THEN
   CREATE TRIGGER fileplane_commit_guard BEFORE UPDATE OR DELETE ON public.iceberg_tables
   FOR EACH ROW EXECUTE FUNCTION qualification.file_catalog_guard();
 END IF;
END $$;
