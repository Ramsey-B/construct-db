FROM trinodb/trino:483@sha256:db58cc93e593a2706553745f276bb119c9810e69918be56ecde088ba7ccb0534
# Load only the native connectors and type dependencies used by this profile.
# PostgreSQL initializes Geometry support even when the control schema has none.
# The upstream distribution otherwise initializes every bundled plugin, even
# without a matching catalog.
# Keep the pinned upstream binaries intact; this is an allowlisted plugin root,
# not a fork or a dependency-pruning script.
USER root
RUN mkdir /etc/trino/constructdb-plugins \
    && ln -s /usr/lib/trino/plugin/iceberg /etc/trino/constructdb-plugins/iceberg \
    && ln -s /usr/lib/trino/plugin/postgresql /etc/trino/constructdb-plugins/postgresql \
    && ln -s /usr/lib/trino/plugin/geospatial /etc/trino/constructdb-plugins/geospatial
USER trino:trino
COPY config.properties jvm.config /etc/trino/
COPY lake.properties /etc/trino/constructdb-catalog/lake.properties
COPY control.properties /etc/trino/constructdb-catalog/control.properties
