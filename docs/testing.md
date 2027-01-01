# 测试与可靠性验证（Testing）

> 本文记录 GoMQ v1.0 的并发、生命周期、Goroutine 泄漏、故障注入与 pprof 验证方法及结果。所有测试只使用 Go 标准库 `testing`、`go test -race`、`go test -bench` 与 `pprof`。

## 1. 全量门禁命令

每个阶段交付前执行：

```bash
gofmt -l .
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

S7 验收时上述命令全部通过（`gofmt -l .` 无输出，`go vet` / `go build` 无错误，普通测试与 `-race` 测试全部 `ok`）。S7 新增的并发与故障测试在 `-race` 下重复 3 轮通过。

## 2. 并发、关闭与泄漏验收

| 验收项 | 测试 | 验证内容 |
|---|---|---|
| 100 并发 Producer | `internal/network/TestConcurrent100ProducersAndGoroutineLeak` | 100 个独立 TCP Producer 连接并发向同一分区各发布 5 条（共 500 条）；校验 Offset 全局唯一且连续 `0..499`；新消费者按批 FETCH+ACK 逐条核对顺序 |
| 多 Consumer 同时消费 | `internal/network/TestConcurrentMultipleConsumerPartitions` | 4 个 Consumer 同属一个 Group，并发拥有、FETCH、ACK 4 个 Partition；逐分区校验 Offset 连续与提交位点 `30/30`，互不串扰 |
| 并发发送与 ACK | `internal/network/TestConcurrentPublishAndConsumeSameTopic` | 独立 Producer/Consumer 连接在同一分区上并发 PUBLISH、FETCH、ACK 200 条；校验有序投递、不重复、提交位点随 ACK 推进 |
| Topic 并发访问 | `internal/broker/TestConcurrentTopicCreateAndAccess` | 并发创建 24 个唯一 Topic、16 个协程竞争创建同一 Topic（仅 1 个成功，其余 `ErrTopicExists`）、并发发布并读取 `Topics()`/`ResolvePartition`；校验 Offset 连续与 Topic 数量 |
| 关闭时在途请求排空 | `internal/network/TestShutdownDrainsInFlightPublish` | 发送 100 条 PUBLISH 批量帧；服务端已进入处理器（`conn.inflight > 0`）后调用 `Server.Shutdown`；在途批次仍完整落盘并返回每一条 `OK` 与 Offset `0..99`，连接随后关闭，Broker 可继续读取 |
| 关闭时长轮询中断 | `internal/network/TestShutdownWhileLongPoll` | 5s 长轮询 FETCH 在 Shutdown 时快速返回错误；连接与会话计数归零；Shutdown 幂等 |
| 关闭后 Goroutine 回收 | `internal/network/TestConcurrent100ProducersAndGoroutineLeak`、`TestShutdownReturnsGoroutinesToBaseline` | 关闭全部客户端、`Server.Shutdown`、`Broker.Shutdown` 后活动连接/会话为 0，Goroutine 数在 3s 内回到基线 +2 以内 |
| 存储并发读写 | `internal/storage/TestConcurrentAppendAndRead` | 并发追加与持续读取下 Offset 连续、无数据竞争 |
| 消费组并发拉取 | `internal/broker/TestConcurrentFetchSameGroupNoDuplicates` | 多 Worker 同组并发 FETCH+ACK 不重复投递 |

S7 关闭语义：`Server.Shutdown` 置关闭标志并关闭 Listener（不再接收新连接/新请求），取消 server 级长轮询 Context（仅中断阻塞中的 FETCH），立即关闭空闲连接；已经进入处理器的 PUBLISH/ACK/NACK 使用独立连接 Context 继续执行，完成响应写回后连接读循环检查关闭标志并退出。这样既保证在途请求排空，又不会等待长轮询自然超时。

## 3. 六类故障注入矩阵

| # | 故障类别 | 注入方式 | 期望不变量 | 自动化测试 | 结果 |
|---|---|---|---|---|---|
| 1 | 发送中断开 | 客户端发送合法 PUBLISH 帧的前半段后直接关闭 TCP 连接 | 半帧被丢弃且不产生幽灵消息；Broker 保持可用，后续消息从 Offset 0 正常写入/读取 | `internal/network/TestFaultInjectionSendDisconnect`、`TestHalfPacketStickyFramesAndAbruptClose` | 通过 |
| 2 | 消费中退出 | 消费者 FETCH 后仅 ACK 部分消息即关闭连接（未 ACK 消息仍在 In-flight） | 释放所有权与 In-flight；新 Owner 从已提交位点继续投递未确认消息，不跳过也不丢原消息 | `internal/network/TestConsumerNetworkDisconnectReleasesOwnershipAndRedelivers`、`internal/broker/TestConsumerOwnershipHeartbeatAndSessionRelease` | 通过 |
| 3 | Broker 异常退出 | 真实 Broker+TCP 子进程写入过程中随机时刻强制终止（Unix `SIGKILL` / Windows `TerminateProcess`），重启后校验 | 只要已向 Producer 返回成功，重启后所有已确认消息可读、Offset 连续、无重复无丢失 | `tests/recovery/TestKill9RecoveryTwentyRounds`（20 轮） | 通过 |
| 4 | 日志尾部不完整 | 截断最后一条记录为半条/合法部分前缀/空 Segment；或强杀后遗留撕裂尾部 | 仅合法不完整尾部被 `Truncate` + `fsync`，索引按需重建，重启继续从连续 Offset 追加；完整记录 CRC 错与中间损坏 fail fast 不截断 | `internal/storage/TestRecoveryTruncatesIncompleteLastTailAndRebuildsIndex`、`TestRecoveryHandlesTornPrefixesAndEmptyLastSegment`、`TestRecoveryFailsFastOnCorruptionAtTailOrMiddle`、`internal/broker/TestBrokerRecoveryRepairsTornTailAndLogsDuration` | 通过 |
| 5 | ACK 丢失 | 消费者 ACK 一条后连接断开，未 ACK 的消息（及丢失的 ACK 响应）由新 Owner 重投；随后幂等重试已提交的 ACK | 已提交位点保留；未确认消息重新投递；重复 ACK 幂等且不重复推进位点 | `internal/network/TestFaultInjectionACKLost`、`TestConsumerNetworkVisibilityRedelivery`、`internal/broker/TestAck` | 通过 |
| 6 | 磁盘写失败 | WAL 写入/`fsync`/Segment 创建/索引写失败注入；offsets 日志写失败；关闭分区日志模拟发布失败；DLQ 日志写失败 | 失败批次不确认、不推进高水位/提交位点；后续写入粘性失败或返回 `STORAGE_ERROR`；内存状态保持不变，DLQ 可重试不丢原消息 | `internal/storage/TestWALWriteFailureIsSticky`、`TestSyncFailureDoesNotAckAppend`、`TestSegmentCreationSyncFailureCleansUpFiles`、`TestIndexWriteFailureIsSticky`、`TestOffsetsLogAppendFailureIsStickyAndTransactional`、`internal/broker/TestConsumerAckStorageFailureKeepsState`、`TestPublishStorageFailureDoesNotAdvanceHighWatermark`、`TestNackExistingDLQWriteFailureKeepsState` | 通过 |

补充：发送中断开、Broker 异常退出、日志尾部不完整、磁盘写失败在 S2～S4 已前置实现；S5 补充消费中退出与 ACK 持久化失败；S6 补充重试/DLQ 相关失败窗口；S7 增加显式 ACK 丢失编排、在途发布排空与综合并发/泄漏验证。

## 4. pprof 定位与优化记录

### 4.1 基线分析

对存储读路径运行可复现 Benchmark：

```bash
go test -run '^$' -bench '^BenchmarkPartitionLogReadSequential$' -benchtime=2s -benchmem -count=3 ./internal/storage
```

并用测试二进制的 `-test.cpuprofile` / `-test.memprofile` 采集 CPU 与 Heap Profile（单批 100 条记录、索引间隔 64 字节、4096 条历史消息，覆盖消费者小批量 FETCH 的典型读路径）。

基线结果：`~1.81–2.09 ms/op`、`260,628 B/op`、`424 allocs/op`。

Profile 定位：

- **Heap**：约 53.6% 的累计分配来自 `lookupIndexPosition`（先 `os.ReadFile` 整个 `.idx`，再 `parseIndexForRead` 构造 `[]IndexEntry`）；约 23.7% 来自每次 `Read` 新建 64 KiB `bufio.Reader`。这两个热点在每次小批量 FETCH 都会触发。
- **CPU**：约 74.8% 样本落在 `runtime.cgocall`（文件系统调用），`PartitionLog.Read` 累计约 70.4%；其中整文件读取/解析索引与打开/关闭 Segment、索引文件占主要部分。
- **Block/Mutex**：100 并发 Producer 压测下 Block 时间约 74.6% 在 `runtime.selectgo`，对应等待分区 WAL 组提交响应 Channel（符合 `batch` 刷盘策略的等待语义）；Mutex profile 累计竞争延迟较低，未发现死锁或异常锁热点。

### 4.2 优化内容

1. `lookupIndexPosition` 改为基于 `.idx` 固定 16 字节栈缓冲的 `ReadAt` 二分查找（`O(log n)`），不再整文件读取并分配 `[]IndexEntry`；保留严格 Header 校验、尾随不完整条目忽略、`Position < maxSize` 与 `Offset <= target` 前缀约束。
2. `PartitionLog.Read` 使用 `sync.Pool` 复用 64 KiB `bufio.Reader`，读取结束 `Reset(nil)` 归还，避免每次 FETCH 大对象分配。
3. 读输出切片按 `min(maxCount, highWatermark-offset)` 预分配，减少小批量读取的切片扩容。

### 4.3 优化前后对比

| 指标（`BenchmarkPartitionLogReadSequential-16`，2s，2 轮） | 优化前 | 优化后 |
|---|---:|---:|
| 耗时 | 1.81–2.09 ms/op | 1.88–2.01 ms/op（基本持平，磁盘文件打开占主导） |
| 分配字节 | 260,628 B/op | 34,180–34,572 B/op（约 -86.6%） |
| 分配次数 | 424 allocs/op | 415–417 allocs/op |

优化后重新采集 CPU Profile：`os.OpenFile` 约占 55.9%、`lookupIndexPosition` 约占 43.1%（含索引文件打开/Stat/`ReadAt`），`runtime.cgocall` 占 91.2%。说明内存分配热点已解决，剩余主要开销是每次小批量 FETCH 对 Segment 与索引文件的打开/关闭系统调用；该部分保留为 S8 Benchmark 阶段的后续优化项（例如只读文件句柄缓存），不在 S7 引入额外复杂度。

## 5. G7 门禁结论

- `go test -race ./...` 全绿：通过。
- 无 Goroutine 泄漏：100 并发 Producer + 多 Consumer 负载关闭后活动连接/会话归零并回到基线，通过。
- 6 类故障注入全部通过并记录于本文第 3 节：通过。
- 至少 1 次 pprof 定位与优化记录：完成 Heap/CPU/Block/Mutex 分析及索引查找、缓冲复用、输出预分配优化，结果见第 4 节，通过。

## 6. S8 可观测性与部署验证

- `internal/observability/metrics_test.go`：计数器/延迟/活跃 gauge 记录、`Snapshot()` 聚合、Prometheus exposition 文本与 nil-safe 行为。
- `internal/httpapi/server_test.go`：健康检查（Running 200 / 非 Running 503 统一错误）、Broker 信息、创建 Topic（201、重复 409、未知字段 400、保留 `__` 前缀名 400）、列表/详情/404、`/api/v1/consumers` 与 `/api/v1/metrics` JSON、Prometheus 文本关键字（含 storage_bytes/consumer_lag/active_connections/go_goroutines）；独立 Server 启动/关闭幂等。
- `cmd/broker/main_test.go`：真实启动 `run`，通过 HTTP 创建 Topic，TCP SDK 完成 PUBLISH/FETCH/ACK 后校验 `/api/v1/metrics` 与独立 Prometheus `/metrics`；取消 Context 后退出码 0；`metrics.enabled=false` 时不占用 Prometheus 端口。
- Docker Compose 实测（本机 Windows 11 + Docker Desktop 29.7.2 / Compose v5.3.1）：因宿主 8080 被占用，使用 `GOMQ_TCP_PORT=19092`、`GOMQ_HTTP_PORT=18080`、`GOMQ_METRICS_PORT=19090` 启动；容器以 `uid=10001(gomq)` 运行，healthcheck 达到 `healthy`；HTTP 创建 `order.created`（3 分区）、`gomqctl` 发布并 FETCH 到消息、`/api/v1/metrics` 与 `/metrics` 均返回预期指标；`docker compose restart gomq` 后健康检查恢复且未提交消息可再次 FETCH（持久化卷与恢复有效）；`docker compose down` 正常停止。
- Benchmark：完整 108 单元结果与复现命令见 [benchmark.md](benchmark.md)（`go test -count=1 ./...` 与 `-race` 在 S8 代码合入后全部通过）。

## 7. v1.0.x 整改验证（Unreleased）

- 新增/补充测试：
  - `internal/storage`：读句柄缓存并发与 `Close` 清理、`TotalSize` 原子计数、恢复后空尾部 Segment 读取、`offsets.log` 阈值压缩/重开/追加、组提交与失败注入回归。
  - `internal/broker`：批量 PUBLISH 连续 Offset/原子失败、细粒度 consumer 锁与并发会话、空闲状态清理与 committed 重载、活跃引用保护、指标标签基数上限（`_invalid`/`_unknown`/`_other`）、DLQ 长名称与字节/Header 预算、内部 `__` Topic 发布保护。
  - `internal/config` / `internal/httpapi` / `internal/network` / `pkg/client` / `cmd/gomqctl`：旧 `producer.batch_timeout` YAML 兼容与未知字段拒绝、HTTP JSON 404/405 与内部错误脱敏、SDK `Close` 中断/`ErrBroken`/`PublishBatch` 部分成功、CLI ClientID 唯一性。
- 验证门槛：`gofmt -l .` 无输出，`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过；`tests/recovery` 强制终止 20 轮在 `-race` 下多轮复验通过。
- 完整 Benchmark 已重跑并更新 [benchmark.md](benchmark.md) 与 [benchmark-results.json](benchmark-results.json)：相对 v1.0.0，`sync` 单元 msg/s 中位数 `893 → 5,737`（6.42×，36/36 提升），`batch` `3,317 → 8,720`（2.63×，34/36 提升）；`batch` 10 KiB × 并发 100 × batch 50/100 两个单元回退（−29%/−27%）已记录为后续调优项。
- Docker 冒烟：当前代码重建镜像并以 `uid=10001(gomq)` 运行达到 `healthy`；完成 HTTP 创建 Topic、`gomqctl publish`、`docker compose restart` 后 `gomqctl fetch` 读回未提交消息、Prometheus `/metrics` 指标输出验证，并清理测试容器与卷。
- 依赖与仓库卫生：`go.mod`/`go.sum` 相对 v1.0.0 无变化（直接外部依赖仅 `gopkg.in/yaml.v3` 与 `github.com/prometheus/client_golang`）；已扫描跟踪文件，无本机绝对路径、密钥或未跟踪的本地数据/环境文件。