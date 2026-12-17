FROM golang:1.24.13-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY tests/architecture ./tests/architecture
COPY internal ./internal
COPY cmd/json-reader ./cmd/json-reader
COPY cmd/json-reader-broker ./cmd/json-reader-broker
ARG QUALIFICATION_RACE=""
RUN test -z "$QUALIFICATION_RACE" || test "$QUALIFICATION_RACE" = "-race"
RUN --mount=type=cache,id=json-storage-architecture-go,target=/root/.cache/go-build go build $QUALIFICATION_RACE -o /usr/local/bin/json-reader ./cmd/json-reader
RUN --mount=type=cache,id=json-storage-architecture-go,target=/root/.cache/go-build go build $QUALIFICATION_RACE -o /usr/local/bin/json-reader-broker ./cmd/json-reader-broker
# Reference native access is limited to the qualification harness, NOT json-reader.
RUN --mount=type=cache,id=json-storage-architecture-go,target=/root/.cache/go-build go test $QUALIFICATION_RACE -tags authority_reference -c -o /usr/local/bin/architecture-test ./tests/architecture
RUN ARCHITECTURE_INSTALL_EXTENSIONS=1 architecture-test -test.run '^TestInstallExtensions$' -test.v

FROM debian:bookworm-slim
ENV GORACE=halt_on_error=1
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/architecture-test /usr/local/bin/architecture-test
COPY --from=build /usr/local/bin/json-reader /usr/local/bin/json-reader
COPY --from=build /usr/local/bin/json-reader-broker /usr/local/bin/json-reader-broker
COPY --from=build /root/.duckdb /root/.duckdb
COPY --from=build /root/.duckdb /opt/duckdb
ENTRYPOINT ["architecture-test"]
CMD ["-test.run=^TestLakeProcessIsolation$", "-test.v", "-test.timeout=120s"]
