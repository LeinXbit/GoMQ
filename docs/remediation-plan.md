# GoMQ v1.0 审计整改开发方案

本方案基于 v1.0.0 代码审计结果制定，目标是在不引入新依赖、不改变对外协议语义的前提下，优先修复高影响性能/延迟问题，再补齐边界缺陷与读路径性能，最后用全量回归、`-race` 和 Benchmark 验证。每个阶段独立提交，避免一次性大改。

## 审计结论摘要

- v1.0 的 24 项功能目标已完成，全量测试通过，但存在 2 个 P0 级性能/延迟问题和多处 P1/P2 潜在缺陷。
- P0-1：PUBLISH 帧内多条记录逐条调用 `PublishMessage`，存储层逐条请求；默认 `storage.flush_interval=100ms` 下，`batch` 策略单条同步发布延迟可达约 100ms，且帧内 N 条记录串行等待 N 次。
- P0-2：全局 `consumerMu` 在分区读盘、ACK/`offsets.log` fsync 期间长期持锁，导致不同 Consumer Group 的 FETCH/ACK/NACK/心跳/统计互相阻塞；`offsets.log` 追加完全串行。
- P1/P2：DLQ 名称长度与消息尺寸边界、SDK 超时/Close/部分成功语义、`gomqctl` 默认 ClientID、HTTP 错误泄露与超时、内部 Topic 保护、读路径句柄缓存、offsets 压缩与指标基数治理等。

## 阶段 1：P0 性能与并发延迟修复（已完成）

### 1.1 真正批量 PUBLISH

- `Broker.PublishBatch(ctx, topic, partition, msgs)`：一次分区查找、一次 `Partition.appendBatch`、一次 `PartitionLog.AppendBatch`、一次通知广播与指标更新；`PublishMessage` 保持单条 API 并复用同一路径。
- `Partition.appendBatch`：批量转换为 `[]storage.Record`，保留每条消息时间戳语义（零值使用同一批次接收时间），写成功后仅广播一次。
- 网络层 `handlePublish`：先按原顺序校验并解析全部记录，再将连续、同一 `(topic, partition)` 的有效记录聚合为一次 `PublishBatch`；校验失败记录保持各自独立状态码，任一存储错误使其所在批次及后续未写入有效记录全部失败，符合 `docs/protocol.md` 的 `STORAGE_ERROR` 语义。
- 存储层 `gatherBatch`：先非阻塞排空已经排队的 appends，再按 `flush_interval` 等待剩余请求，降低并发下额外等待。

### 1.2 默认刷盘等待策略

- `storage.flush_interval` 默认值由 `100ms` 调整为 `2ms`（`internal/config`、`configs/gomq.yaml`、`storage/wal.go` 兜底值及 README 同步更新）。
- 保留 `batch` 策略与 `sync` 策略语义不变：`sync` 每请求一次 fsync；`batch` 按批大小或 `flush_interval` 组提交。

### 1.3 消费者状态细粒度锁

- `consumerMu` 仅保护 `consumers` 注册表与 `offsetsLog` 指针；每个 `(group, topic, partition)` 的 `consumerState` 新增独立 `mu`。
- `Fetch`/`tryFetch`、`Ack`、`Nack`、`Heartbeat`、`AttachClientSession`、`ReleaseSession`、`Stats`、`ConsumerGroups` 改为快照状态指针后逐 key 加锁，释放注册表锁后再进入状态操作；`consumerNotify` 使用独立轻量互斥锁广播。
- `Nack` 的 DLQ 路径继续保持“释放状态锁 → 确保 DLQ Topic → 重新加锁校验”的锁顺序，避免与 Broker 锁形成环路。

### 1.4 offsets.log 组提交

- `storage.OffsetsLog` 增加单 writer goroutine 与请求队列：并发 `Append` 在 writer 中合并为一次组合写入与一次 `fsync`（组提交），每个调用方仍需等待自身记录持久化后才返回。
- 保持原有失败语义：写入/fsync 失败时回滚文件、内存 committed map 不变、后续追加粘性失败；`Close` 排空队列并幂等；保留启动恢复与损坏/回退检测逻辑。

### 1.5 回归测试

- `internal/storage`: `AppendBatch` 多条记录一次写盘/一次 sync；并发 offsets 追加组提交与全量条目校验；原失败注入与恢复测试保持通过。
- `internal/broker`: 批量发布连续 Offset、时间戳保留、批量读取回放；存储失败时整批原子失败且高水位不推进。
- 既有网络混合 PUBLISH 帧与 100 条批量 PUBLISH 停机排空测试继续覆盖部分成功、顺序与批量语义。
- 验证门槛：`gofmt -l .` 无输出，`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过。

## 阶段 2：P1 边界缺陷修复（已完成）

### 2.1 DLQ 边界

- `model.DLQTopicName`：短名称保持 `__dlq.<source>` 兼容；超过 128 字节时生成 `__dlq.<source 前 105 字节>.<SHA-256 前 16 位十六进制>`，长度恒为 128、合法、确定性且抗长公共前缀冲突。
- `buildDLQMessage` 按 `broker.max_message_size` 做字节与 Header 数量预算：优先保留原 ID/Key/Value 与用户 Header，再按优先级添加 DLQ 元数据；`gomq-dlq-error` 截断到剩余预算，空间不足时省略可选元数据 Header；64 个 Header 满载或消息本身已到上限时仍可成功死信，原消息内容不丢。
- 保留原有失败语义：DLQ 创建/写入或 `offsets.log` 提交失败时内存状态、In-flight 与提交位点不变，可重试并允许 DLQ 重复。

### 2.2 SDK Client

- 拆分 `pkg/client` 调用锁（`callMu`）与连接状态锁（`stateMu`）；`Close` 不再等待阻塞请求，可立即关闭底层连接并中断长轮询/读写。
- 超时、取消、传输错误、帧类型/RequestID/Command 不匹配或响应包络解码失败后关闭连接并记录 broken 状态；后续调用返回新增的 `ErrBroken`（显式 `Close` 后返回 `ErrClosed`），避免迟到响应污染下一条请求；协议层正常错误响应（`StatusError` / ERROR frame）不破坏连接。
- `PublishBatch` 始终按输入顺序返回逐条 `PublishResult`（被拒记录 `Partition=-1`、Offset 0），部分失败时同时返回已成功记录的 Partition/Offset/Timestamp 与错误（单条失败为 `*protocol.StatusError`，多条失败用 `errors.Join` 聚合），调用方仅重试失败记录即可避免重复写入。

### 2.3 `gomqctl`

- `ping` / `publish` / `fetch` 默认 ClientID 改为 `gomqctl-<command>-<pid>-<进程内原子序号>`，并发运行不再因同 ClientID 被 Fencing。

### 2.4 HTTP 与管理接口

- HTTP Server 补齐 `ReadTimeout=10s`、`WriteTimeout=10s`、`IdleTimeout=60s`（保留 `ReadHeaderTimeout=5s`），Prometheus Server 同样配置超时。
- 未匹配路径返回 JSON `404 NOT_FOUND`；已知路径方法不匹配返回 JSON `405 METHOD_NOT_ALLOWED` 并设置 `Allow`；`POST /api/v1/topics` 未预期内部错误记录服务端日志，响应仅返回 `500 INTERNAL_ERROR` / `internal server error`，不再泄露本地路径。
- 内部 `__` Topic 发布保护：客户端网络层 `preparePublish` 与 Broker `PublishBatch`/`PublishMessage` 均拒绝向 `__` 前缀 Topic 发布（`INVALID_TOPIC` / `ErrInvalidTopicName`）；FETCH 路径保持允许读取 `__dlq.*` 用于消费与审计。

### 2.5 进程健壮性

- Prometheus HTTP 服务异常退出时将非 `http.ErrServerClosed` 错误写入通知 channel；主进程 `select` 监听信号与 metrics 错误，异常时执行优雅关闭并以非零状态码退出。

### 2.6 回归测试与验证

- 新增/补充测试：长 Topic 名 DLQ 命名与消费、临界 `max_message_size`/64 Header/超长错误截断的 DLQ 预算、内部 Topic 发布拒绝与 DLQ FETCH 可用性、Client `Close` 中断阻塞调用、超时/取消后 broken 状态、`PublishBatch` 部分成功与多错误聚合、`gomqctl` 默认 ClientID 唯一性与并发 ping、HTTP JSON 404/405、内部错误脱敏、HTTP Server 超时配置、Prometheus Serve 异常通知。
- 验证门槛：`gofmt -l .` 无输出，`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过。

## 阶段 3：性能优化与可观测性治理（已完成）

1. 读路径：新增 `internal/storage/readcache.go`，每 Partition 缓存最多 8 个只读 Segment `.log`/`.idx` 句柄（引用计数 + 空闲 LRU 淘汰，句柄满载时临时句柄兜底），`Close` 关闭缓存并等待在途引用释放；`Read` 用 `LastOffset` 二分定位起始 Segment 并兼容恢复后的空尾部活跃 Segment，日志读取改用 `io.SectionReader` + 复用 `bufio.Reader`，索引查找在缓存 `.idx` 句柄上 `ReadAt` 二分；`ReadRecord` 复用内部解码并直接返回新建缓冲的字段视图，避免二次拷贝（公开 `DecodeRecord` 保持独立拷贝语义）；`PartitionLog.TotalSize` 改由写路径 `atomic.Int64` 原子计数维护。
2. `offsets.log` 压缩/快照：`OpenOffsetsLogWithOptions` 支持注入压缩阈值（默认文件 ≥ 4 MiB 且冗余记录 ≥ 1024 条）；writer 在追加响应后按排序的全部最新 Key 生成保留最新 Timestamp 的完整 `OffsetEntry` 快照，写 `offsets.log.compact.tmp` → `fsync` → 原子 rename 覆盖 → 目录同步 → 重新打开；替换前失败保留原日志并退避重试，替换后失败进入粘性失败状态；恢复、同 Key 单调校验、尾部截断与组提交语义保持不变。
3. 指标与内存治理：`internal/observability` 将越界 Partition 归一为 `_invalid`；Broker 的 topic 标签按校验/存在性归一为 `_invalid`/`_unknown`/真实 Topic，消费组标签在 Broker 内最多保留 256 个不同合法名称，超出后统一为 `_other`；`consumerState` 增加受 `consumerMu` 保护的 `refs` 与原子 `lastUsed`，Fetch/Ack/Nack 全程持有引用；`Start` 启动空闲清理 janitor，`Shutdown` 停止并等待，默认 10 分钟无引用、无有效 owner、purge 后 in-flight/retry/乱序 ACK 均为空才从注册表删除，持久化 committed 下次访问时从 `offsets.log` 重新加载。
4. 配置治理：移除未接入存储写路径的 `producer.batch_timeout`（默认值、校验、环境变量 `GOMQ_PRODUCER_BATCH_TIMEOUT` 与 `configs/gomq.yaml` 示例项），通过 `ProducerConfig.UnmarshalYAML` 兼容旧 YAML 中的该键并忽略其值，同时继续拒绝未知 Producer 字段。
5. 回归与验证：
   - 新增测试覆盖读缓存并发/关闭清理、`TotalSize`、恢复后空尾部 Segment 读取、offsets 压缩/重开/追加、越界 Partition 标签、未知/内部 Topic 与消费组标签基数上限、空闲 consumer 状态清理与 committed 重载、活跃引用保护、旧 `producer.batch_timeout` YAML 兼容与未知字段拒绝。
   - `gofmt -l .` 无输出，`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过（含 `TestKill9RecoveryTwentyRounds` 多轮复验）。
   - 完整 108 单元 Benchmark 重跑并更新 `docs/benchmark.md` 与 `docs/benchmark-results.json`：相对 v1.0.0 基线，`sync` 单元 msg/s 中位数 893 → 5,737（6.42×，36/36 提升），`batch` 3,317 → 8,720（2.63×，34/36 提升）；`batch` 10 KiB × 并发 100 × batch 50/100 两个单元回退（−29%/−27%），已记录为后续调优目标；未改动的 memory 基线本轮吞吐也低约 43%，提示存在宿主机波动。
   - Docker 冒烟：当前代码重新构建 `gomq:v1.0.0` 镜像，以 `GOMQ_TCP_PORT=19192`、`GOMQ_HTTP_PORT=18180`、`GOMQ_METRICS_PORT=19190` 启动 Compose；容器以 `uid=10001(gomq)` 运行并达到 `healthy`；HTTP 创建 `smoke.topic`，容器内 `gomqctl publish` 写入后 `docker compose restart`，恢复健康后 `gomqctl fetch` 读回未提交消息；重启后再次发布并确认 `/metrics` 输出 `gomq_messages_published_total` 与 `gomq_storage_bytes`；最后 `docker compose down -v` 清理测试容器与卷。

## 阶段 4：发布收尾（已完成）

- 更新 `CHANGELOG.md`（Unreleased，含 Changed/Removed/Fixed 分类）、`README.md`（补充 `producer.batch_size` 配置表项、旧 `batch_timeout` 兼容说明、`offsets.log` 自动压缩与空闲状态清理/标签基数说明，并澄清限制项仅针对消息日志自动保留/压缩）及 `docs/protocol.md`、`docs/storage.md`、`docs/architecture.md`、`docs/message-lifecycle.md`、`docs/testing.md` 中受影响的说明。
- 确认 `go.mod`/`go.sum` 相对 v1.0.0 无变化，直接外部依赖仍仅 `gopkg.in/yaml.v3` 与 `github.com/prometheus/client_golang`。
- 扫描全部跟踪文件，未发现本机绝对路径、密钥、凭证或未跟踪的本地数据/环境文件；工作区保持干净。
- 按主题整理提交并推送到 `origin/main`；未创建 `v1.0.1` 标签或 Release，等待验收后再评估是否发布。
