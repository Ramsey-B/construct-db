-- Bootstrap only for this new private database. Iceberg JDBC schema V1,
-- checked against Apache Iceberg 1.11.0 JdbcUtil (used by Trino 483).
CREATE TABLE iceberg_tables (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    metadata_location VARCHAR(1000),
    previous_metadata_location VARCHAR(1000),
    iceberg_type VARCHAR(5),
    PRIMARY KEY (catalog_name, table_namespace, table_name)
);
CREATE TABLE iceberg_namespace_properties (
    catalog_name VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    property_key VARCHAR(255),
    property_value VARCHAR(1000),
    PRIMARY KEY (catalog_name, namespace, property_key)
);
CREATE SCHEMA qualification;
CREATE TABLE qualification.bootstrap(version INTEGER PRIMARY KEY);
INSERT INTO qualification.bootstrap VALUES (1);
-- Application view registry, not part of the Iceberg catalog schema.
CREATE TABLE qualification.views (
    fixture TEXT NOT NULL,
    revision BIGINT NOT NULL,
    snapshots JSONB NOT NULL,
    PRIMARY KEY (fixture, revision)
);
CREATE TABLE qualification.current_view (
    fixture TEXT PRIMARY KEY,
    revision BIGINT NOT NULL
);
