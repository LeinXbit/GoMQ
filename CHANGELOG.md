# Changelog

All notable changes to GoMQ are documented here. The format follows Keep a Changelog and semantic versioning for releases.

## [Unreleased]

### Changed

- WAL read path now caches up to 8 read-only segment log/index handles per partition with reference-counted LRU eviction, uses `SectionReader` instead of shared file cursors, binary-searches segments/index entries, and decodes `ReadRecord` payload fields without a second copy.
- `PartitionLog.TotalSize` is maintained as an atomic write-path counter instead of walking segments under the partition lock.
- `offsets.log` now automatically compacts to a sorted latest-per-key snapshot after enough superseded records (default 4 MiB and 1024 redundant records), using temp file + `fsync` + atomic rename; recovery and regression-detection semantics are unchanged.
- Prometheus labels are bounded: invalid names and out-of-range partitions collapse to `_invalid`, unknown valid topics to `_unknown`, and consumer group labels beyond 256 distinct values to `_other`.
- Idle in-memory consumer state is evicted by a background janitor after 10 minutes without active references or owner/in-flight/retry state; committed offsets stay durable and are reloaded on demand.
- Default `storage.flush_interval` reduced from `100ms` to `2ms` so single-request `batch`-policy publishes do not pay a fixed 100ms latency.
- `PartitionLog` batch gathering now drains already-queued append requests before waiting out `flush_interval`.
- Consumer offset persist log now uses a group-commit writer: concurrent ACKs across groups coalesce into one write and one `fsync` while each caller still waits for its own durable offset.
- SDK `Client.Close` now interrupts in-flight calls immediately, and the SDK exports `ErrBroken` when a connection was invalidated by timeout, cancellation, transport failure, or protocol desynchronization.
- `PublishBatch` now returns partial per-record results together with errors for rejected records instead of discarding successful offsets.
- `gomqctl` default client IDs now include the process ID and an atomic sequence suffix so concurrent invocations do not fence each other.
- HTTP management API now configures read, write, and idle timeouts, returns JSON 404/405 responses (with `Allow` on 405), and hides internal error details behind generic `500 INTERNAL_ERROR` responses.
- Prometheus HTTP server failures now notify the broker process, which performs a graceful shutdown and exits non-zero.

### Removed

- Removed the unused `producer.batch_timeout` configuration field, environment variable, and sample entry; legacy YAML files containing `producer.batch_timeout` still load and the value is ignored.

### Fixed

- Reading with a recovered empty trailing active segment no longer fails with a false "offset not covered by segments" corruption error (segment lookup now uses a monotonic `LastOffset` search and skips empty segments).
- PUBLISH frames now write contiguous records targeting the same partition in one `Broker.PublishBatch` / storage `AppendBatch` request, returning contiguous offsets and preserving per-record validation results and `STORAGE_ERROR` semantics.
- Consumer-group state uses per-`(group, topic, partition)` locks instead of holding a global lock across FETCH disk reads, ACK/NACK offset commits, and heartbeat/stat scans, so unrelated groups no longer serialize behind one partition's I/O.
- DLQ topics for source names longer than 128 bytes now use a deterministic truncated plus SHA-256 suffix name instead of failing topic creation.
- DLQ message construction now respects `broker.max_message_size` with byte/header budgets: original payload and user headers are preserved, optional metadata is omitted when space is tight, and oversized error text is truncated so near-limit messages can still be dead-lettered.
- Client PUBLISH to internal `__`-prefixed topics (including `__dlq.*`) is rejected with `INVALID_TOPIC` at both the network and broker layers, while FETCH on DLQ topics remains available for consumers and audit tools.

## [v1.0.0] - 2026-12-30

### Added

- Single-node GoMQ broker executable (`cmd/broker`) and operational CLI (`cmd/gomqctl`).
- Custom TCP binary protocol with CRC32C framing, strict decoding, status codes, and request/response correlation.
- Topics and partitions with key-hash and round-robin routing.
- Per-partition WAL storage with binary records, CRC checks, rolling segments, sparse offset indexes, and index rebuild on open.
- `sync` and group-commit `batch` durability policies with configurable flush interval.
- Startup crash recovery: legal incomplete last-tail repair, fail-fast detection of middle corruption with file/offset diagnostics, and recovery logging.
- Consumer groups with static partition ownership, reconnect fencing, in-flight visibility windows, out-of-order ACK tracking, and durable contiguous committed offsets.
- Retry and dead-letter handling: NACK, exponential backoff, ordered per-partition redelivery, and `__dlq.<topic>` topics with original-message metadata headers.
- Go client SDK (`pkg/client`) for publish, batch publish, fetch, ack, nack, heartbeat, and ping.
- HTTP management API: health, broker info, topics, consumers, and JSON metrics snapshot.
- Prometheus metrics endpoint on a dedicated port with publish/consume/failure/retry/DLQ counters, latency histograms, connection/session gauges, storage bytes, and consumer lag.
- Structured `slog` logging with text and JSON formats.
- Multi-stage Dockerfile, Docker Compose deployment, and `.dockerignore`.
- GitHub Actions CI: gofmt check, `go vet`, build, unit/integration tests, `-race`, and Docker image build.
- Standardized benchmark suite (`cmd/benchmark`) and reproducible PowerShell/Bash scripts covering the D15 matrix.
- English technical README, architecture/protocol/storage/lifecycle/design/testing/benchmark documentation, OpenAPI description, and benchmark results.

### Reliability

- Graceful shutdown drains in-flight publish/ack/nack requests and interrupts long-poll fetches promptly.
- Real-process forced-termination recovery tests verify acknowledged messages survive restarts with contiguous offsets.
- Race detector, goroutine-leak checks, fault-injection tests, and concurrency tests are part of the regular verification gate.

### Known Limitations

- Single node only; no replication, clustering, or failover.
- No exactly-once delivery, transactions, dynamic rebalancing, authentication/TLS, or automatic segment retention.
- No web console; operational visibility is through HTTP JSON endpoints, Prometheus metrics, and logs.
