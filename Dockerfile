FROM golang:1.24.13-bookworm AS source
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

FROM source AS test
RUN go build -o /usr/local/bin/json-query ./cmd/json-query
RUN mkdir -p /root/.duckdb && json-query install-extensions
CMD ["go", "test", "./...", "-count=1"]

FROM source AS build
RUN go build -trimpath -o /out/json-query ./cmd/json-query
RUN /out/json-query install-extensions

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/json-query /usr/local/bin/json-query
COPY --from=build /root/.duckdb /root/.duckdb
WORKDIR /app
EXPOSE 8081
ENTRYPOINT ["json-query"]
