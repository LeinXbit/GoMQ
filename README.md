# GoMQ

GoMQ is a lightweight, single-node message broker implemented from scratch in Go. It is built around a small, inspectable core: a custom TCP binary protocol, a Write-Ahead Log (WAL) with segments and sparse indexes, crash recovery, pull consumers with consumer groups, contiguous ACK/offset commits, and at-least-once delivery with retries and dead-letter topics.

The project is intentionally small and dependency-light. It uses only the Go standard library plus `gopkg.in/yaml.v3` for configuration and `github.com/prometheus/client_golang` for metrics.

## Highlights

- **TCP data plane** with length-prefixed binary frames, CRC32C, strict decoding, and request/response correlation.
- **Topics and partitions** with key-hash or round-robin routing.
- **Durable storage**: per-partition WAL, rolling segments, sparse offset-to-position indexes, CRC validation, `sync` and group-commit `batch` policies.
- **Crash recovery**: validates segments on startup, repairs an incomplete last tail, rebuilds indexes when needed, and fails fast on middle-of-log corruption.
- **Consumer groups**: static partition ownership, in-flight visibility windows, out-of-order ACK tracking, contiguous committed-offset persistence, and session fencing.
- **At-least-once delivery**: NACK reporting, per-partition ordered retries with exponential backoff, and automatic `__dlq.<topic>` dead-letter topics with original-message headers.
- **Control plane**: HTTP management API for health, broker info, topics, consumer offsets, and metrics snapshots.
- **Observability**: Prometheus metrics on a dedicated port, plus structured `log/slog` logs.
- **Delivery**: multi-stage Dockerfile, Docker Compose, GitHub Actions CI, Go SDK/CLI, and a reproducible benchmark suite.

## Architecture

```
                TCP data plane                         HTTP control plane
          (binary frames, CRC32C)                    (REST JSON API)
                    │                                      │
                    ▼                                      ▼
          ┌───────────────────┐                  ┌───────────────────┐
          │  internal/network │                  │  internal/httpapi │
          │  server, conn     │                  │  management API   │
          └─────────┬─────────┘                  └─────────┬─────────┘
                    └──────────────┬───────────────────────┘
                                   ▼
                         ┌───────────────────┐
                         │  internal/broker  │
                         │ lifecycle, topics │
                         │ groups, retry/DLQ │
                         └─────────┬─────────┘
                                   ▼
                         ┌───────────────────┐
                         │  internal/storage │
                         │ WAL, segments,    │
                         │ sparse index,     │
                         │ offsets log       │
                         └───────────────────┘
```

Supporting packages:

- `pkg/protocol` — wire frame and command codecs shared by server and clients.
- `pkg/client` — synchronous Go SDK (produce, batch produce, fetch, ack, nack, heartbeat).
- `cmd/broker` — broker process entry point.
- `cmd/gomqctl` — small operational CLI.
- `cmd/benchmark` — reproducible benchmark runner.
- `internal/config` — defaults, YAML loading, `GOMQ_*` environment overrides, flags, validation.
- `internal/model` — domain types and name/limit validation.
- `internal/observability` — `slog` logger and Prometheus metrics.

See [docs/architecture.md](docs/architecture.md) for the full component and lifecycle design.

## Quick Start

### Requirements

- Go 1.26 or newer (see `go.mod`)
- Docker and Docker Compose (optional, for container deployment)

### Run locally

```bash
go run ./cmd/broker -config configs/gomq.yaml
```

The broker listens on:

- TCP data plane: `127.0.0.1:9092`
- HTTP management API: `127.0.0.1:8080`
- Prometheus metrics: `127.0.0.1:9090/metrics` (when `metrics.enabled: true`)

Create a topic and inspect the broker:

```bash
curl -s -X POST http://127.0.0.1:8080/api/v1/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"order.created","partitions":3}'

curl -s http://127.0.0.1:8080/api/v1/health
curl -s http://127.0.0.1:8080/api/v1/metrics
```

Publish and consume with the CLI:

```bash
go run ./cmd/gomqctl publish -topic order.created -partition 0 -key order-1 -value "hello"
go run ./cmd/gomqctl fetch   -topic order.created -group order-service -partition 0 -max 10
```

### Run with Docker Compose

```bash
docker compose up --build -d
docker compose ps
```

The container runs the broker as a non-root user with a named volume for `/data`. Host ports are bound to loopback (`127.0.0.1`) because v1.0 has no authentication. If any host port is already in use or reserved by the OS, remap it without changing the container ports:

```bash
GOMQ_TCP_PORT=19092 GOMQ_HTTP_PORT=18080 GOMQ_METRICS_PORT=19090 docker compose up -d
```

Wait for the health check to become healthy, then use the same HTTP/CLI examples against the mapped ports. Stop with:

```bash
docker compose down
```

## Configuration

Configuration precedence is: built-in defaults < YAML file < `GOMQ_*` environment variables < startup flags. Unknown YAML fields are rejected (the legacy `producer.batch_timeout` key is accepted and ignored). See [configs/gomq.yaml](configs/gomq.yaml) for a complete example.

Key settings:

| Setting | Default | Description |
|---|---|---|
| `broker.host` | `127.0.0.1` | Bind address for TCP, HTTP API, and metrics |
| `broker.port` | `9092` | TCP data-plane port |
| `broker.http_port` | `8080` | HTTP management API port |
| `broker.data_dir` | `./data` | WAL, metadata, and consumer offsets directory |
| `broker.max_message_size` | `1048576` | Maximum encoded message payload bytes |
| `storage.sync_policy` | `batch` | `sync` (fsync per append) or `batch` (group commit) |
| `storage.flush_interval` | `2ms` | Maximum batch group-commit wait |
| `producer.batch_size` | `100` | Maximum records coalesced into one group-commit batch |
| `consumer.visibility_timeout` | `30s` | In-flight delivery visibility lease |
| `consumer.session_timeout` | `30s` | Idle ownership lease timeout |
| `retry.max_retries` | `3` | NACK failures before moving to DLQ |
| `metrics.enabled` | `true` | Expose Prometheus `/metrics` on `metrics.port` |
| `metrics.port` | `9090` | Prometheus metrics port |

Startup flags: `-config`, `-host`, `-port`, `-http-port`, `-data-dir`, `-sync-policy`, `-log-level`.

## HTTP Management API

All responses use `application/json`. Errors use a uniform shape:

```json
{"error":{"code":"TOPIC_ALREADY_EXISTS","message":"topic \"order.created\" already exists"}}
```

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/v1/health` | Broker health check |
| `GET` | `/api/v1/brokers` | Broker ID, version, state, topic count |
| `POST` | `/api/v1/topics` | Create a topic (`{"name":"...","partitions":3}`) |
| `GET` | `/api/v1/topics` | List topics |
| `GET` | `/api/v1/topics/{name}` | Topic detail |
| `GET` | `/api/v1/consumers` | Consumer groups and committed offsets |
| `GET` | `/api/v1/metrics` | JSON metrics snapshot |

v1.0 does not implement authentication or authorization. The default bind address is loopback; do not expose the control plane directly to untrusted networks.

## Wire Protocol and SDK

The data plane uses a compact binary protocol documented in [docs/protocol.md](docs/protocol.md). Commands:

- `CONNECT`, `PING`, `HEARTBEAT`
- `PUBLISH` (single or batch records per frame)
- `FETCH` (long-poll pull with owner leasing and in-flight tracking)
- `ACK` (batch acknowledgements, contiguous committed watermark)
- `NACK` (failure report with retry/DLQ outcome)
- `ERROR`

Minimal Go SDK usage:

```go
cl, err := client.Dial(ctx, "127.0.0.1:9092", client.Options{
    Role: client.RoleBoth,
})
if err != nil {
    return err
}
defer cl.Close()

if _, err := cl.Publish(ctx, "order.created", 0, client.Message{
    MessageID: []byte("order-1"),
    Value:     []byte("hello"),
}); err != nil {
    return err
}

res, err := cl.Fetch(ctx, "order-service", "order.created", 0, 10, 0)
if err != nil {
    return err
}
if len(res.Messages) > 0 {
    _, err = cl.Ack(ctx, "order-service", "order.created", 0, []uint64{res.Messages[0].Offset})
}
```

## Delivery Semantics

- **Durability**: a successful PUBLISH response is returned only after the record satisfies the configured sync policy. `batch` uses a per-partition writer goroutine and group commit up to `producer.batch_size` or `storage.flush_interval`.
- **Recovery**: the last segment's legal incomplete tail is truncated on startup; CRC errors or corruption in the middle of the log fail startup with a file/offset location. See [docs/storage.md](docs/storage.md).
- **Consumption**: a FETCH claims partition ownership for the session; messages enter a bounded in-flight window with a visibility timeout. FETCH does not advance committed offsets. ACK advances the contiguous watermark and persists it to `consumer_offsets/offsets.log` before returning; `offsets.log` automatically compacts to a latest-per-key snapshot after enough superseded records, and idle in-memory consumer state is evicted while committed offsets remain durable.
- **Failure handling**: NACK schedules ordered per-partition retries with exponential backoff; after `retry.max_retries` failures the message is written to `__dlq.<topic>` before the original offset is committed. DLQ entries preserve original identity metadata in headers. Client PUBLISH to broker-managed `__` topics is rejected with `INVALID_TOPIC`, while FETCH remains available for consuming and auditing DLQ topics; long source names use a compact deterministic DLQ topic name, and DLQ metadata is budgeted to fit `broker.max_message_size`.
- **At-least-once**: disconnects, lost ACK responses, visibility expiry, or crashes can cause redelivery. Consumers should be idempotent. See [docs/message-lifecycle.md](docs/message-lifecycle.md).

## Observability

Prometheus metrics are served on `metrics.port` at `GET /metrics` when `metrics.enabled` is true. Core metrics include:

- `gomq_messages_published_total{topic,partition}`
- `gomq_publish_failures_total{topic,partition}`
- `gomq_messages_consumed_total{group,topic,partition}`
- `gomq_consume_failures_total{group,topic,partition}`
- `gomq_retries_total{group,topic,partition}`
- `gomq_dlq_messages_total{group,topic,partition}`
- `gomq_publish_duration_seconds`, `gomq_fetch_duration_seconds`, `gomq_ack_duration_seconds`
- `gomq_active_connections`, `gomq_active_sessions`
- `gomq_storage_bytes{topic,partition}`, `gomq_consumer_lag{group,topic,partition}`

Go runtime and process collectors are also registered. `GET /api/v1/metrics` exposes a small JSON snapshot for quick inspection without a Prometheus server. Metric label cardinality is bounded: invalid names use `_invalid`, valid unknown topics use `_unknown`, out-of-range partition IDs use `_invalid`, and after 256 distinct valid consumer group names additional groups share `_other`. Idle in-memory consumer state (default 10 minutes, no active owner/in-flight/retry state) is evicted while committed offsets remain durable in `offsets.log` and are reloaded on the next access.

Logs use `log/slog` with configurable `text` or `json` format and `debug/info/warn/error` levels.

## Benchmark

The benchmark suite follows the standardized matrix in [docs/design-decisions.md](docs/design-decisions.md) (D15): message size × producer concurrency × durability policy × publish batch size, with warm-up, fixed-duration measurements, at least three rounds per cell, and medians.

```bash
go run ./cmd/benchmark \
  -duration 500ms -warmup 100ms -rounds 3 \
  -out docs/benchmark-results.json \
  -markdown docs/benchmark.md
```

or:

```bash
make benchmark
./scripts/benchmark.sh        # bash
./scripts/benchmark.ps1       # PowerShell
```

The runner reports producer throughput, publish RPC latency P50/P95/P99, end-to-end latency P50/P95/P99, CPU, memory, process disk-write throughput/IOPS, and goroutine count. `memory` is an in-process queue baseline; `sync` and `batch` exercise the real broker over TCP. See [docs/benchmark.md](docs/benchmark.md) for measured results on the reference machine and notes on reproducing them.

## Testing

```bash
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

The suite covers protocol framing, WAL/index/CRC behavior, recovery with torn tails and corruption, real-process `kill -9` recovery rounds, consumer group offsets and redelivery, retry/DLQ failure windows, concurrency, graceful shutdown draining, fault injection, HTTP API, and metrics. Details and evidence are recorded in [docs/testing.md](docs/testing.md).

## Documentation

- [docs/architecture.md](docs/architecture.md) — components, data flow, locking, and lifecycle
- [docs/protocol.md](docs/protocol.md) — TCP frame format, commands, status codes, HTTP API
- [docs/storage.md](docs/storage.md) — disk layout, record format, segments, sparse indexes, recovery
- [docs/message-lifecycle.md](docs/message-lifecycle.md) — message states, in-flight/ACK/offset semantics, retry/DLQ crash windows
- [docs/design-decisions.md](docs/design-decisions.md) — architectural decisions and trade-offs
- [docs/testing.md](docs/testing.md) — reliability and concurrency verification
- [docs/benchmark.md](docs/benchmark.md) — benchmark environment, matrix, and results
- [docs/development-plan.md](docs/development-plan.md) — delivery plan and acceptance records
- [api/openapi.yaml](api/openapi.yaml) — OpenAPI description of the HTTP management API

## Scope and Limitations

GoMQ v1.0 is intentionally a single-node broker. It does not provide:

- clustering, replication, leader election, or failover
- exactly-once semantics or transactions
- dynamic consumer-group rebalancing
- authentication/authorization or TLS
- Web UI or Grafana dashboards (metrics only)
- automatic WAL segment retention/deletion or message-log compaction (the small `consumer_offsets/offsets.log` file does compact automatically)

Message log directories grow with retained messages; operators are responsible for capacity planning and offline archival/cleanup. See [docs/storage.md](docs/storage.md) for disk growth notes.

## License

MIT — see [LICENSE](LICENSE).
