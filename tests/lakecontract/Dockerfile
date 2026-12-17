FROM golang:1.26.8@sha256:3c3e25a4da13fd0478eed2df1eb35a0e667094a7124d3993a6a1d30f71c17e79
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY internal/lakemaintenance/go.mod internal/lakemaintenance/go.sum ./internal/lakemaintenance/
RUN cd internal/lakemaintenance && go mod download
COPY internal/lakemaintenance ./internal/lakemaintenance
ARG LAKE_SCOPED_COMMIT="0"
ARG LAKE_COMPACTOR_RACE="1"
RUN --mount=type=cache,id=json-storage-lake-go,target=/root/.cache/go-build \
    cd internal/lakemaintenance && \
    if [ "$LAKE_SCOPED_COMMIT" = "1" ]; then \
      go run ./cmd/scoped-module -out /tmp/scoped-module && \
      go test -race -modfile /tmp/scoped-module/go.mod -tags scopedcommit ./... && \
      if [ "$LAKE_COMPACTOR_RACE" = "1" ]; then race_flag=-race; elif [ "$LAKE_COMPACTOR_RACE" = "0" ]; then race_flag=; else exit 1; fi && \
      go build $race_flag -modfile /tmp/scoped-module/go.mod -tags scopedcommit -o /usr/local/bin/lake-compact ./cmd/lake-compact; \
    elif [ "$LAKE_SCOPED_COMMIT" = "0" ]; then \
      go test -race ./... && \
      if [ "$LAKE_COMPACTOR_RACE" = "1" ]; then race_flag=-race; elif [ "$LAKE_COMPACTOR_RACE" = "0" ]; then race_flag=; else exit 1; fi && \
      go build $race_flag -o /usr/local/bin/lake-compact ./cmd/lake-compact; \
    else exit 1; fi
COPY tests/lakecontract ./tests/lakecontract
COPY tests/schemafixture ./tests/schemafixture
COPY tests/architecture/integration_inventory.json ./tests/architecture/integration_inventory.json
COPY internal/lakerecords ./internal/lakerecords
COPY internal/execution ./internal/execution
COPY internal/fieldvalue ./internal/fieldvalue
COPY internal/records ./internal/records
COPY internal/backgroundwork ./internal/backgroundwork
COPY internal/jsonprofile ./internal/jsonprofile
COPY internal/schemacatalog ./internal/schemacatalog
COPY internal/schemapg ./internal/schemapg
COPY internal/metanav ./internal/metanav
COPY internal/metasemantic ./internal/metasemantic
COPY internal/embeddingwire ./internal/embeddingwire
COPY internal/queryspec ./internal/queryspec
COPY internal/collectionapi ./internal/collectionapi
COPY internal/modelwire ./internal/modelwire
COPY internal/volumeworld ./internal/volumeworld
ARG LAKE_TEST_RACE=""
RUN --mount=type=cache,id=json-storage-lake-go,target=/root/.cache/go-build \
    (test -z "$LAKE_TEST_RACE" || test "$LAKE_TEST_RACE" = "-race") && \
    go test $LAKE_TEST_RACE -c -o /usr/local/bin/lake-test ./tests/lakecontract
ENV LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions
RUN LAKE_INSTALL_EXTENSIONS=1 lake-test -test.run '^TestInstallLakeExtensions$' -test.v
WORKDIR /src/tests/lakecontract
ENTRYPOINT ["lake-test"]
CMD ["-test.run", "^TestLakeCatalogLifecycle$", "-test.v", "-test.timeout", "180s"]
