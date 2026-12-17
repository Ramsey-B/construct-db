package lakerecords

// Retained v2 source bindings and table-name fences, independent of task writers.
// Existing rows remain in place; only obsolete writer foreign keys are detached.
const countSummaryCompatDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_source_sets (
 namespace TEXT NOT NULL,id TEXT NOT NULL,generation TEXT NOT NULL,tenant TEXT NOT NULL,source_revision BIGINT NOT NULL,
 expected BIGINT NOT NULL CHECK(expected>0),count BIGINT NOT NULL DEFAULT 0,
 root TEXT NOT NULL,last_collection TEXT NOT NULL DEFAULT '',digest_key_id TEXT NOT NULL DEFAULT '',
 has_exports BOOLEAN NOT NULL DEFAULT false,sealed BOOLEAN NOT NULL DEFAULT false,
 PRIMARY KEY(namespace,id),UNIQUE(namespace,generation)
);
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_source_entries (
 namespace TEXT NOT NULL,set_id TEXT NOT NULL,ordinal BIGINT NOT NULL,collection TEXT COLLATE "C" NOT NULL,
 collection_hash TEXT NOT NULL CHECK(length(collection_hash)=64),
 build TEXT NOT NULL,definition BYTEA NOT NULL CHECK(octet_length(definition)<=65536),checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,set_id,ordinal),UNIQUE(namespace,set_id,collection_hash),UNIQUE(namespace,set_id,build),
 FOREIGN KEY(namespace,set_id) REFERENCES lake_admission.count_summary_source_sets(namespace,id)
);
ALTER TABLE lake_admission.count_summary_source_sets DROP CONSTRAINT IF EXISTS count_summary_source_sets_namespace_generation_fkey;
ALTER TABLE lake_admission.count_summary_source_entries DROP CONSTRAINT IF EXISTS count_summary_source_entries_namespace_build_fkey;
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_retired_tables (
 namespace TEXT NOT NULL,table_name TEXT NOT NULL,generation TEXT NOT NULL,
 PRIMARY KEY(namespace,table_name)
);
ALTER TABLE lake_admission.count_summary_retired_tables DROP CONSTRAINT IF EXISTS count_summary_retired_tables_namespace_generation_fkey;
CREATE INDEX IF NOT EXISTS count_summary_projection_values_name ON lake_admission.count_summary_projections(namespace,values_table_name);
CREATE INDEX IF NOT EXISTS count_summary_projection_fields_name ON lake_admission.count_summary_projections(namespace,fields_table_name);
CREATE INDEX IF NOT EXISTS count_summary_pin_values_name ON lake_admission.count_summary_projection_pins(namespace,values_table_name);
CREATE INDEX IF NOT EXISTS count_summary_pin_fields_name ON lake_admission.count_summary_projection_pins(namespace,fields_table_name);
`
