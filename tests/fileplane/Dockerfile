FROM golang:1.26.8@sha256:3c3e25a4da13fd0478eed2df1eb35a0e667094a7124d3993a6a1d30f71c17e79
ENV GOTOOLCHAIN=local GOMAXPROCS=2
WORKDIR /workspace
COPY go.mod go.sum ./
COPY internal/execution/trino ./internal/execution/trino
COPY internal/jsonprofile ./internal/jsonprofile
COPY tests/fileplane ./tests/fileplane
WORKDIR /workspace/tests/fileplane
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go test -mod=readonly -c -o /fileplane.test . && go build -mod=readonly -o /profile-worker ./cmd/profile-worker && go build -mod=readonly -o /migration-worker ./cmd/migration-worker
CMD ["/fileplane.test", "-test.v", "-test.timeout=10m"]
