# GoMQ 架构设计

> 状态：v1.0 基线（S1 冻结；S5 Consumer Group / ACK / Owner 租约 / offsets.log 与 S6 Retry / DLQ 已落地；v1.0.x 整改已落地，见第 17 节）
> 关联文档：[protocol.md](protocol.md) · [storage.md](storage.md) · [message-lifecycle.md](message-lifecycle.md) · [design-decisions.md](design-decisions.md) · [development-plan.md](development-plan.md)

## 1. 定位与边界

GoMQ 是用 Go 从零实现的单节点消息中间件（Lightweight Message Broker），目标是**把一条消息从 Producer 发出到被 Consumer 确认的全链路讲清楚、做正确、可验证**。

v1.0 能力边界：

- 单节点 Broker，数据面使用 TCP 自定义二进制协议，控制面使用 HTTP REST。
- Topic / Partition，追加写消息日志（WAL + Segment + Sparse Index）。
- 崩溃恢复：进程被强制终止后，已确认的持久化消息不丢失。
- Pull Consumer、Consumer Group（静态分配）、有限 In-flight 窗口、连续 ACK 位点。
- At-least-once 投递、失败重试、指数退避、死信队列（DLQ）。
- Prometheus 指标、结构化日志、Docker 部署、可复现 Benchmark。

v1.0 明确不做：多节点集群、Raft、跨节点复制、多副本容灾、Exactly-once、事务消息、动态 Rebalance、延迟消息、消息压缩、认证鉴权、Web 控制台、Grafana 看板、自动数据清理。

## 2. 总体结构

```
┌─────────────────────────────────────────────────────────────────────┐
│                           Client Layer                              │
│   pkg/client (Producer/Consumer SDK)      cmd/gomqctl (CLI)         │
└───────────────┬──────────────────────────────────┬──────────────────┘
                │ TCP 数据面（二进制帧）             │ HTTP 控制面（REST）
                ▼                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                          Network Layer                              │
│  internal/network: TCP Server · Frame Codec · Connection · Handler  │
│  HTTP Management API（net/http）                                     │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                           Broker Layer                              │
│  internal/broker: Lifecycle · Topic/Partition Registry              │
│  internal/broker/consumer.go (S5): Consumer State · Ownership       │
│  internal/broker/retry.go (S6): Retry State · DLQ Writer            │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                          Message Layer                              │
│  Partition Append/Fetch · In-flight Tracker · ACK Watermark         │
│  Retry Queue · DLQ                                                  │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                          Storage Layer                              │
│  internal/storage: WAL · Segment · Sparse Index · Recovery          │
│  Topic Metadata (topics.json) · Consumer Offset Log (offsets.log)   │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        Infrastructure Layer                         │
│  internal/config · internal/observability · internal/model          │
│  Goroutine / Channel / Context / slog / Prometheus                   │
└─────────────────────────────────────────────────────────────────────┘
```

架构原则：

1. **网络层不直接操作磁盘**，所有写入/读取都经过 Message 层与 Storage 接口。
2. **领域模型不持有运行时实现**：`internal/model` 只放消息与元数据的纯数据结构及校验规则。
3. **接口只在需要替换实现或隔离测试处定义**（如 `Storage`、`Producer`、`Consumer`），不为每个结构体造接口。
4. **WAL 是唯一事实来源**：内存状态（主题注册表、高水位、索引、位点）都必须能从磁盘重建。
5. **每个模块可替换、每个功能可测试、每种失败有明确行为。**

## 3. 目录规划与职责

```
gomq/
├── cmd/
│   ├── broker/        # Broker 进程入口（S1）
│   ├── gomqctl/       # 运维/演示 CLI（S2 起，S8 完善）
│   └── benchmark/     # 压测入口（S8）
├── internal/
│   ├── broker/        # Broker 生命周期、Topic/Partition、Consumer Group 状态（consumer.go）、重试与 DLQ（retry.go）
│   ├── config/        # 默认值 + YAML + 环境变量 + 启动参数 + 校验
│   ├── model/         # Message / Topic / Partition / ConsumerGroup 领域类型与校验
│   ├── network/       # TCP Server、帧编解码、连接、请求分发
│   ├── storage/       # WAL/Segment/Index/Recovery、Topic 元数据、Offsets 日志
│   └── observability/ # slog 日志、Prometheus 指标
├── pkg/
│   ├── client/        # Go 客户端 SDK
│   └── protocol/      # 帧与命令编解码（客户端/服务端共享）
├── api/               # openapi.yaml（S8）
├── configs/           # gomq.yaml 示例配置
├── deployments/       # Dockerfile / docker-compose.yml（S8）
├── tests/             # integration / reliability / benchmark（随阶段补充）
├── docs/              # 设计文档
├── Makefile
├── go.mod
└── README.md
```

## 4. 核心数据流

### 4.1 发布路径（PUBLISH）

```
Producer ──TCP帧──▶ Connection Reader ──▶ Handler
                                            │ 校验帧/命令/参数
                                            ▼
                                  Topic/Partition Router
                                  （显式 Partition 或 Key 哈希）
                                            ▼
                                  Partition Writer（每分区串行）
                                            ▼
                                  WAL Append（记录编码 + CRC）
                                            ▼
                                  刷盘策略：sync / batch
                                            ▼
                             返回 (Partition, Offset, Timestamp)
```

- 同一 Partition 的写入由该分区的写入执行单元串行完成，保证 Offset 单调递增且顺序与日志一致。
- 只有满足当前 `storage.sync_policy` 的持久化条件后，PUBLISH 成功响应才返回。

### 4.2 消费与确认路径（FETCH / ACK / NACK）

```
Consumer ──FETCH──▶ Handler ──▶ Group Coordinator（校验 Partition 所有权）
                                    ▼
                              In-flight Tracker（登记租约）
                                    ▼
                              从 Commit Offset 之后读取 WAL
                                    ▼
                              返回消息，等待 ACK / NACK / 租约超时

Consumer ──ACK───▶ In-flight Tracker 标记已确认 → 尝试推进连续水位
                                    │ 水位推进时追加 offsets.log 并 fsync
                                    ▼
                              返回 CommittedOffset

Consumer ──NACK──▶ Retry Manager：尝试次数 +1
                                    ├─ 未超限：退避后重投原 Offset（阻塞该分区新拉取）
                                    └─ 超限：追加 DLQ（持久化）→ 原 Offset 视为已确认
```

详细状态与崩溃语义见 [message-lifecycle.md](message-lifecycle.md)。

## 5. 并发模型

| 机制 | 使用位置 | 说明 |
|---|---|---|
| Goroutine | 每连接读/写循环、每分区 WAL Writer、offsets.log 单 writer、空闲 consumer janitor | 每个 Goroutine 都有明确退出路径，由 Context、连接关闭、Broker Shutdown 或关闭信号驱动；重试/租约到期仍由 FETCH 长轮询与请求路径惰性处理，不引入后台重试 Goroutine |
| Channel | 发布请求交给 Partition Writer、offsets.log 组提交队列、关闭信号 | 用于传递所有权与任务；不把全部逻辑塞进 Channel |
| Mutex / RWMutex | Broker 状态、Topic 注册表、`consumerMu`、每 `consumerState.mu`、`PartitionLog` 锁与读缓存 `readMu`、指标标签 limiter | 保护短临界区；`consumerMu` 只保护 `consumers` 注册表、状态引用计数与 `offsetsLog` 指针，具体状态由独立 `st.mu` 保护；DLQ Topic 创建在释放 `st.mu` 后执行并按锁顺序重新加锁复核；读缓存句柄使用引用计数与 LRU 淘汰 |
| Atomic | 计数器、指标、状态快照、`PartitionLog.TotalSize`、`consumerState.lastUsed` | 轻量计数与无锁读 |
| Context | 请求超时、优雅关闭、长轮询 FETCH | 取消信号向下传递，阻塞操作必须可中断；连接 Context 与服务级长轮询 Context 分离，Shutdown 只取消长轮询、不取消已进入处理器的写请求 |
| 在途请求计数 | `network.Server` 连接级 `inflight` | 每个连接串行处理 Request/Response；请求进入处理器时在 `Server.mu` 下计数，Shutdown 据其区分空闲连接（立即关闭）与在途请求（排空后关闭） |
| Worker Pool | 当前 v1.0 重试/DLQ 不引入独立 Worker Pool | DLQ 写入复用目标分区 WAL Writer；重试到期由长轮询唤醒后同步重投 |

并发原则：

- **同一 Partition 写入串行、跨 Partition 并行**。
- **同一 Consumer Group 的同一 Partition 同一时刻只有一个 Owner Consumer**；但该 Consumer 可持有有限数量（`consumer.max_inflight`）的在途消息。
- **不按最大 ACK 推进位点**：只提交连续水位（见消息生命周期文档）。
- 锁顺序：`b.mu` 保护 Broker 状态与 Topic 注册表；`consumerMu` 只保护 `consumers` 注册表、`refs` 与 `offsetsLog` 指针，不跨 FETCH 读盘、ACK/NACK 提交或会话扫描持有；每个 `(group, topic, partition)` 由独立 `st.mu` 串行化其状态，空消费者清理 janitor 遵循 `consumerMu → st.mu` 顺序。NACK 在需要创建/查找 DLQ Topic 时先释放 `st.mu`，执行 `ensureDLQTopic`（获取 `b.mu`）后重新加锁并复核所有权、In-flight 与 Attempt 状态；`Fetch`/`Ack`/`Nack` 通过 `refs` 固定状态避免被 janitor 回收。`p.append`/`p.read` 不获取 Broker 或消费组锁；存储层每 Partition 读缓存与 offsets.log writer 使用各自的内部锁。
- **关闭时在途请求排空（S7）**：每连接读循环在完整读到一个 Request 帧后登记 `inflight`，处理并写回响应后清除；`Server.Shutdown` 在 `Server.mu` 下置 `shuttingDown`、快照空闲连接并立即关闭；长轮询 FETCH 的 Context 合并连接 Context 与服务级长轮询 Context，Shutdown 取消后者使长轮询快速返回；已进入处理器的 PUBLISH/ACK/NACK 使用连接自身 Context 继续执行，响应写回后读循环发现关闭标志并退出，连接关闭并释放会话。因此不会出现“关闭时取消正在落盘的发布请求”或“等待长轮询自然超时”两类问题。

## 6. 生命周期与优雅关闭

### 6.1 Broker 状态机

```
New ──Start()──▶ Starting ──成功──▶ Running ──Shutdown()──▶ Stopping ──▶ Stopped
                      └──失败──▶ Stopped                                ▲
New ──Shutdown()──────────────────────────────────────────────────────────┘
```

- `Start`：创建必要目录 → 加载 Topic 元数据 → 校验/恢复各分区 WAL 与索引 → 恢复 Consumer Offsets → 进入 `Running`。S2 起网络监听由进程入口在 Broker 进入 `Running` 后创建并启动 `network.Server`，Broker 本身不直接持有 Listener；关闭时先 `Server.Shutdown` 停止接收新连接/新请求、中断长轮询并排空已接收请求后关闭连接，再 `Broker.Shutdown`。
- 启动任一步骤失败：不进入 `Running`，返回带上下文的错误，进程以非零码退出。

### 6.2 优雅关闭顺序

1. 停止接收新连接与新请求（关闭 Listener）。
2. 拒绝新的发布请求，等待在途请求完成或超时。
3. 刷新各 Partition Writer 缓冲区并 `fsync` 活跃 Segment。
4. 刷新 Consumer Offsets 日志。
5. 关闭日志文件、停止后台 Goroutine（等待 WaitGroup）。
6. 状态置为 `Stopped`，进程退出。

S1 阶段仅包含状态机与元数据落盘；S2 接入 TCP 服务与内存分区日志（`network.Server` 由进程入口启动并在 Broker 关闭前关闭）；S3 将分区日志替换为每分区独立 WAL Writer，`Broker.Shutdown` 通过关闭各 Topic/Partition 日志排空已接收追加请求、同步活动 Segment 与索引并关闭文件；S4 补齐启动恢复（扫描校验、最后 Segment 合法不完整尾部截断、索引重建与恢复耗时日志）；S5 接入内存 Consumer 状态与持久化 `offsets.log`，`Broker.Shutdown` 在关闭分区日志后关闭 offsets 日志（offsets 记录由单 writer 组提交，每个调用方返回前包含自身记录的 `fsync` 已完成；空闲 consumer janitor 在关闭阶段先停止并等待退出）；S6 的重试与 DLQ 写入均在请求处理路径内完成（无独立后台重试 Goroutine/队列），DLQ 本地副本已按分区刷盘策略落盘；S7 明确 `Server.Shutdown` 的在途排空语义（关闭空闲连接、取消长轮询、已进入处理器的写请求完成后写回响应再关闭连接），关闭顺序不变。

## 7. 错误模型

- 内部错误使用 `errors.Is/As` 可判定的哨兵错误或类型化错误，并携带上下文（topic、partition、offset、file、position）。
- 协议层错误映射为 [protocol.md](protocol.md) 中的状态码；未知内部错误统一返回 `INTERNAL_ERROR`，不回传堆栈或敏感路径。
- 存储层错误区分：参数/配置错误、非法的持久化状态（损坏）、临时 IO 错误。**磁盘写入或 `fsync` 失败绝不能向 Producer/Consumer 返回成功。** S3 中分区 WAL 写/刷盘失败后进入粘性失败状态（`ErrStorageFailed`），该批次及其后的写入均失败；S5 中 `offsets.log` 写/刷盘失败同样保持内存位点不变、回滚文件并粘性失败；Broker 以 `ErrStorageFailure` / `ErrMessageTooLarge` 暴露，协议层分别映射为 `STORAGE_ERROR` / `MESSAGE_TOO_LARGE`，不向客户端泄露内部路径。
- Consumer 错误模型（S5）：非 Owner 的 FETCH 返回 `PARTITION_OWNED_BY_OTHER`，非 Owner 的 ACK/NACK 返回 `NOT_PARTITION_OWNER`，非法/不在途 ACK 或 NACK 返回 `INVALID_ACK_OFFSET`；租约到期或连接断开释放的所有权与在途状态不持久化，已提交位点保留。
- 重试/DLQ 错误模型（S6）：NACK 错误信息超过 512 字节返回 `INVALID_REQUEST`；DLQ Topic 创建/写入、DLQ 源消息读取或原 Offset `offsets.log` 提交失败统一以 `ErrStorageFailure` 暴露并映射为 `STORAGE_ERROR`，内存状态（In-flight、RetryPending、Acked、CommittedOffset）保持调用前状态，原消息可按可见性/重试流程再次投递，DLQ 允许重复但不丢失原消息。
- 启动恢复遇到不可自动修复的损坏时**快速失败**（fail fast），日志给出 topic、partition、Segment 文件与字节位置；只有最后一个 Segment 末尾物理不完整且从未确认的记录会被自动截断，完整记录 CRC 错误或中间损坏一律拒绝启动。
- 启动恢复日志记录每个分区的恢复耗时与修复统计（`recovery_duration`、`truncated_bytes`、`indexes_rebuilt`、`next_offset`），失败路径同样记录耗时与错误。

## 8. 可观测性

- 日志：`log/slog` 结构化输出，默认字段 `time/level/msg`，业务字段 `component`、`broker_id`、`topic`、`partition`、`offset`、`request_id`、`error`；高频消息路径禁止逐条 INFO 日志。
- 指标（S8）：发布/消费/失败计数、发布/消费耗时、活跃连接数、存储字节数、消费积压、重试次数、DLQ 数量；标签值有界（非法名称/越界 Partition → `_invalid`，未知合法 Topic → `_unknown`，消费组超过 256 个不同合法名称后 → `_other`）。
- 内存治理：空闲且无活跃引用的 per-partition consumer 状态默认 10 分钟后由 janitor 清理，committed offset 保留在 `offsets.log` 并按需重载。
- 性能分析：`go test -bench`、`-race`、`pprof`（CPU/Heap/Block/Mutex）、`Goroutine` 泄漏检查。

## 9. 依赖约束

外部依赖仅允许：

- `gopkg.in/yaml.v3`：YAML 配置解析。
- `github.com/prometheus/client_golang`：Prometheus 指标暴露。

其余能力均使用 Go 标准库；不引入 Web 框架、RPC 框架、ORM、第三方日志库、第三方测试框架、Raft 库或外部消息中间件。

## 10. S1 已落地范围

- `internal/config`：默认配置、YAML（严格未知字段）、环境变量覆盖、启动参数覆盖、全量校验。
- `internal/observability`：`slog` 日志初始化（text/json、级别）。
- `internal/model`：领域类型与 Topic/Group 名校验。
- `internal/storage`：`meta/topics.json` 原子读写与目录创建（WAL 在 S3 实现）。
- `internal/broker`：生命周期状态机、Topic 创建与重启恢复。
- `cmd/broker`：进程入口、信号处理、优雅关闭。

后续阶段的实现必须与本文件及配套协议/存储/生命周期文档保持一致；若需变更，先更新文档并在 `design-decisions.md` 记录原因。

## 11. S3 已落地范围

- `internal/storage`：Log Record v1 二进制编解码与 CRC32C（Castagnoli）；Segment 文件与 6 位连续编号、按 `storage.segment_size` 滚动、创建前目录同步；稀疏索引 `.idx`（`GMQI`）写入、校验、查找与缺失/损坏时原子重建；每分区独立写 Actor（Channel 批量提交 + `sync`/`batch` 刷盘 + 粘性写失败语义）；按 Offset 的索引定位 + 顺序扫描读路径；打开既有分区时扫描校验全部记录与索引（clean open，尾部修复/kill -9 恢复属 S4）。
- `internal/broker`：Partition 由内存日志替换为 `storage.PartitionLog`，`PublishMessage` 仅在该分区记录按策略落盘后成功；`Fetch` 从 WAL 读取且保留 S2 临时消费游标与长轮询语义；`Start` 打开既有分区 WAL，失败时关闭已打开分区；`Shutdown` 关闭各分区日志排空已接收请求、同步并关闭文件；存储错误映射到 `ErrStorageFailure` / `ErrMessageTooLarge`。
- `internal/network`：协议错误映射补充 `MESSAGE_TOO_LARGE` 与 `STORAGE_ERROR`（后者不返回内部细节）。
- `internal/config` / 依赖约束不变：未新增外部依赖（仅既有 `gopkg.in/yaml.v3`）。

## 12. S4 已落地范围

- `internal/storage`：`OpenPartitionLog` 在打开既有分区时执行完整恢复：列出并校验连续 Segment → 顺序扫描记录（Magic/Version/Flags/Length/Offset 连续/CRC32C）→ 仅对最后一个 Segment 的合法不完整尾部（含截断正文/CRC 与合法字段的部分前缀）执行 `Truncate` + `fsync` → 计算 `nextOffset`/高水位并重建 Segment 元数据 → 校验/原子重建稀疏索引；完整长度 CRC 失败、前缀字段损坏、非法 Length 继续损坏、非最后 Segment 不完整、中间损坏与缺号均 fail fast，错误包含 Segment 文件名与字节位置。
- 恢复日志：成功输出 `partition log recovered`（`topic`、`partition`、`segments`、`records`、`next_offset`、`truncated_bytes`、`indexes_rebuilt`、`recovery_duration`），失败输出 `partition log recovery failed`（含 `error` 与 `recovery_duration`）；`Broker.Start` 在 `broker started` 附带整体 `recovery_duration`，失败时记录 `broker start failed` 并将状态置为 `Stopped`。
- `internal/broker`：分区恢复传入 topic/partition/logger；恢复后的高水位与 Offset 分配连续，截断后的最后 Segment 可直接继续追加。
- `tests/recovery`：启动真实 Broker 子进程做写入，在首条消息确认后的随机时刻强制终止进程（Unix `SIGKILL` / Windows `TerminateProcess`），同一数据目录重启并逐条验证累计已确认消息零丢失且 Offset 连续，共 20 轮。
- 未变更协议编码与依赖；`consumer_offsets/offsets.log` 与 Consumer 提交位点在 S5 实现（已落地，见第 13 节）。

## 13. S5 已落地范围

- `internal/storage/offsets.go`：`GMQO` v1 Consumer Offset 记录编解码与 CRC32C 校验；`OpenOffsetsLog` 顺序扫描恢复最新位点、拒绝同 Key 位点回退与中间损坏/CRC 错误、仅截断合法不完整尾部并 `fsync`；`Append` 追加并 `fsync` 成功后才更新内存位点，写/同步失败回滚文件并进入粘性失败；`Lookup`/`Entries`/`Close`。
- `internal/broker/consumer.go`：每个 `(Group, Topic, Partition)` 独立状态（CommittedOffset、乱序 Acked、In-flight 可见性截止时间、单 Owner 会话租约）；FETCH 首请求声明所有权、同组其它活跃会话返回 `PARTITION_OWNED_BY_OTHER`、按 CommittedOffset 扫描跳过 Acked/In-flight、遵守 `max_inflight` 窗口（满时立即返回空）、`max_poll_records` 与字节软上限，并登记 In-flight 租约；ACK 仅 Owner 可发，Batch 先整体校验后提交，乱序 ACK 仅连续水位前进时追加 `offsets.log` 并 `fsync`，成功后才更新内存；HEARTBEAT 续期会话租约但不延长单条消息固定的可见性截止时间；连接断开/空闲超时释放所有权并清除 In-flight 与未提交乱序 ACK，已提交位点保留；同 ClientID 重连 Fencing 将所有权转移给新会话并丢弃旧在途/乱序 ACK 状态。
- `internal/network`：每连接分配唯一 sessionID 并在 CONNECT 时绑定 ClientID、触发同 ClientID Fencing 所有权转移；FETCH/ACK/HEARTBEAT 携带会话身份；连接清理释放该 sessionID 持有的所有权；补充 `PARTITION_OWNED_BY_OTHER` 与 `NOT_PARTITION_OWNER` 错误状态映射；NACK 仍返回 `NOT_IMPLEMENTED`（S6 实现）。
- `internal/broker` 启动校验：恢复的 `offsets.log` 必须引用已存在的 Topic/Partition 且 `CommittedOffset <=` 分区高水位，否则启动失败并关闭已打开资源；关闭时在分区日志之后关闭 offsets 日志。
- 测试覆盖：乱序 ACK 连续水位与持久化、Group 隔离、窗口满立即返回、可见性超时重投与长轮询唤醒、心跳保活但不延长可见性、空闲租约过期、断连重投、同 ClientID Fencing、offsets 重启恢复、启动校验失败（未知 Topic/Partition、位点超出高水位、CRC 损坏）与合法尾部修复、offsets 写/同步失败粘性与事务性；真实 TCP 连接下的乱序 ACK/Group 隔离/断连/Fencing/可见性重投集成测试；S4 强制终止恢复测试适配 ACK 流程后保持通过。

## 14. S6 已落地范围

- `internal/broker/retry.go`：`Broker.Nack` 与 `NackOutcome`、指数退避计算（`min(initial × 2^(n-1), max)`，毫秒向上取整）、每分区按 Offset 记录的 RetryPending/Attempt 内存状态与最小 Offset 优先重投、`__dlq.<topic>` 首次使用自动创建（Partition 数与原 Topic 一致，沿用原 Partition ID，经 `meta/topics.json` 原子持久化与失败回滚）、DLQ 记录构造（复制 Key/Value/MessageID、Timestamp 为 DLQ 写入时间、过滤原 `gomq-` Header 并追加 9 个 `gomq-dlq-*` 元数据 Header）、先写入 DLQ 再提交原 Offset 的崩溃一致顺序，以及 DLQ/offsets/读取失败时不修改内存状态。
- `internal/broker/consumer.go`：`consumerState` 增加 `retries` 状态并纳入会话释放、空闲超时、同 ClientID Fencing 清理；`selectFetchMessagesLocked` 在存在 RetryPending 时暂停新消息，退避未到期返回等待期限（长轮询唤醒）、到期仅重投最小 Offset 并携带 Attempt；ACK 成功后清除对应 RetryPending；`model.Message.Attempt` 传递投递 Attempt，不写入 WAL 记录。
- `internal/broker/broker.go`：抽取 `createTopicLocked` 供用户 `CreateTopic` 与内部 DLQ Topic 创建复用（统一元数据/目录/打开/失败回滚流程）。
- `internal/network`：NACK 命令落地（解析、错误信息 512 字节校验、Broker 调用、NACK 结果编码与状态映射），`ERR_INVALID_NACK_MESSAGE → INVALID_REQUEST`，FETCH 返回消息携带 Attempt；非 Owner NACK 返回 `NOT_PARTITION_OWNER`，不在途 Offset 返回 `INVALID_ACK_OFFSET`，DLQ/offset 失败返回 `STORAGE_ERROR`。`pkg/client` 新增同步 `Nack` 方法与 `NackResult`。
- 设计取舍：继续采用 D9 顺序阻塞重试（Head-of-line），不引入全局延迟队列/后台重试 Worker；退避与重试计数仅内存保存，断连/Fencing/重启后按首次投递重投。完整崩溃窗口与幂等键见 [message-lifecycle.md](message-lifecycle.md) 第 6 节。
- 测试覆盖：指数退避与上限、重试 3 次后第 4 次失败转 DLQ 的完整 Attempt/RetryAfterMs/CommittedOffset 序列、重试期间暂停新消息且长轮询按退避到期唤醒、正常消息顺序与 ACK 恢复、DLQ 元数据 Header 完整性与 `gomq-` 原 Header 过滤、DLQ Topic 分区布局、所有权/非法 Offset/超大错误信息校验、乱序 NACK 与 ACK 清除重试状态、断连释放/Fencing/重启后 Attempt 重置、最大重试为 0 的立即 DLQ、DLQ Topic 创建失败回滚与状态保持、已存在 DLQ 日志写失败状态保持、DLQ 写入后 offsets 提交失败允许重试产生重复 DLQ；真实 TCP 客户端 NACK 重试→DLQ→继续消费正常消息的全链路测试，SDK `Nack` 编解码与参数校验测试。

## 15. S7 已落地范围

- `internal/network`：`Server` 连接读取循环增加在途请求登记（每次只处理一个请求/响应，`inflight` 由 `Server.mu` 保护）；连接 Context 与服务级长轮询 Context 分离，`handleFetch` 通过 `context.AfterFunc` 合并服务关闭信号以快速取消长轮询；`Server.Shutdown` 停止接收、取消长轮询、立即关闭空闲连接，对已进入处理器的发布/确认请求排空并写回响应后退出，等待连接 Goroutine 回收且保持幂等。
- 并发与可靠性测试：100 并发 TCP Producer（500 条 Offset 连续去重 + 消费者逐条校验 + 关闭后 Goroutine 回基线）、同 Group 4 Consumer 并发消费 4 Partition、Producer/Consumer 同 Topic 并发发布与 ACK、Broker 层并发 Topic 创建与访问、关闭时在途批量 PUBLISH 排空；显式 ACK 丢失与重发幂等、发送中断开半帧丢弃；存储层并发追加/读取继续通过。
- `internal/storage`：基于 Heap/CPU pprof 优化读路径——`lookupIndexPosition` 由整文件读取+切片解析改为 16 字节栈缓冲 `ReadAt` 二分查找（`O(log n)`，保留索引 Header 校验、撕裂尾忽略与 `maxSize` 边界），`Read` 通过 `sync.Pool` 复用 64 KiB `bufio.Reader`，输出切片按可读范围预分配；新增 `BenchmarkPartitionLogReadSequential` 作为可复现性能基线。
- 文档：新增 [testing.md](testing.md)，记录并发/关闭/泄漏验收、六类故障注入矩阵、Race 结果及 pprof 优化前后数据；开发计划与设计决策同步 S7 验收范围。
- 阶段边界：S7 不新增外部依赖，不实现 Prometheus 指标、HTTP 管理 API、Docker 与 CI（属 S8）；读路径剩余文件句柄打开开销记录在 `testing.md`，留待 S8 Benchmark 阶段评估。

## 16. S8 已落地范围

- `internal/observability/metrics.go`：独立 `prometheus.Registry`，注册 Go/Process Collector 与 GoMQ 核心指标——`gomq_messages_published_total{topic,partition}`、`gomq_messages_consumed_total{group,topic,partition}`、`gomq_publish_failures_total`、`gomq_consume_failures_total`、`gomq_retries_total`、`gomq_dlq_messages_total`、发布/FETCH/ACK 延迟直方图、`gomq_active_connections`、`gomq_active_sessions`、`gomq_storage_bytes{topic,partition}`、`gomq_consumer_lag{group,topic,partition}`；所有方法 nil-safe；`Snapshot()` 提供 JSON 聚合快照；`Handler()` 返回 `promhttp` 处理器。
- 指标埋点：`Broker.SetMetrics`、`PublishMessage`/`Fetch`/`Ack`/`Nack` 记录成功/失败/重试/DLQ/延迟与 lag；`CreateTopic`/`Start` 与发布后刷新 storage bytes；`network.Server` 更新活跃连接/会话 gauge。
- `internal/broker/stats.go`：`RuntimeStats`/`Stats()` 实时聚合 topics/partitions/storage_bytes/consumer_lag/MSG 计数；`ConsumerGroups()` 合并 `offsets.log` 与内存会话状态，按 group/topic 排序输出 `model.ConsumerGroup`。
- `internal/httpapi/server.go`：标准库 `net/http` 管理接口——`GET /api/v1/health`、`GET /api/v1/brokers`、`POST/GET /api/v1/topics`、`GET /api/v1/topics/{name}`、`GET /api/v1/consumers`、`GET /api/v1/metrics`；严格 JSON 解析（未知字段/多于一个 JSON 值拒绝）、统一错误格式 `{"error":{"code","message"}}`、`POST` 201/400/409 语义；`Start`/`Shutdown` 幂等优雅启停。
- `cmd/broker/main.go`：装配 Metrics → Broker → TCP Server → HTTP API →（`metrics.enabled` 时）独立 Prometheus `/metrics` Server；启动失败逐级回滚；信号关闭顺序为 HTTP API → Prometheus → TCP → Broker。
- `pkg/client`：新增 `PublishBatch`（单 PUBLISH 帧多条消息，逐条结果返回）。
- `cmd/benchmark`：D15 标准矩阵（消息大小 × 并发 × 策略 × 批量）基准程序，支持 `-duration/-warmup/-rounds/-sizes/-concurrency/-policies/-batches/-out/-markdown`，输出 JSON 与 Markdown；实现固定桶延迟直方图与跨平台进程 CPU/IO/RSS 采集（Windows 进程计数器，Linux/Unix `/proc`）。
- 部署与交付：多阶段 `Dockerfile`（非 root `gomq` 用户、`/data` 卷）、`docker-compose.yml`（loopback 绑定、healthcheck、host 端口可由 `GOMQ_TCP_PORT`/`GOMQ_HTTP_PORT`/`GOMQ_METRICS_PORT` 覆盖）、`.dockerignore`、`.github/workflows/ci.yml`（gofmt/vet/build/test/race + Docker 构建）、`scripts/benchmark.{sh,ps1}`、`Makefile` 新增 benchmark/docker 目标、`README.md`、`CHANGELOG.md`、`api/openapi.yaml`、`docs/benchmark.md` 与原始 `docs/benchmark-results.json`；版本常量升级为 `v1.0.0`。

## 17. v1.0.x 整改落地范围（Unreleased）

完整审计与逐项验证记录见 [remediation-plan.md](remediation-plan.md)，测试证据见 [testing.md](testing.md)，复测结果见 [benchmark.md](benchmark.md)。

- **性能与并发**：同一 PUBLISH 帧内连续、同 `(topic, partition)` 的有效记录聚合为一次 `Broker.PublishBatch` / 分区 `AppendBatch` 写盘并按组返回结果；默认 `storage.flush_interval` 降至 `2ms`，`batch` 组提交先排空已入队请求；全局 `consumerMu` 拆分为注册表短锁 + 每状态 `st.mu`；`offsets.log` 改为单 writer 组提交。
- **存储读路径与位点日志**：每 Partition 最多缓存 8 个只读 Segment `.log`/`.idx` 句柄（引用计数 + LRU 淘汰），`Read` 使用 `LastOffset` 二分、`SectionReader` 读取与索引 `ReadAt` 二分，`ReadRecord` 避免二次拷贝；`PartitionLog.TotalSize` 改为写路径原子计数；`offsets.log` 默认在 ≥ 4 MiB 且 ≥ 1024 条冗余记录后原子压缩为最新位点快照，恢复/单调校验/尾部截断语义不变；修复恢复后空尾部 Segment 读取误报损坏的问题。
- **边界与治理**：DLQ 长 Topic 名确定性截断+SHA-256、DLQ 消息字节/Header 预算；客户端 PUBLISH 拒绝内部 `__` 前缀 Topic（FETCH 仍可审计 DLQ）；SDK 拆分调用/状态锁、`Close` 中断在途调用、`ErrBroken` 与 `PublishBatch` 部分成功语义；`gomqctl` 默认 ClientID 唯一化；HTTP 管理与 Prometheus 服务增加超时、JSON 404/405、内部错误脱敏及异常退出通知；指标标签基数受限；空闲 consumer 状态清理；移除未使用的 `producer.batch_timeout`（旧 YAML 兼容忽略）。
- **约束**：未新增第三方依赖（仍仅 `gopkg.in/yaml.v3` 与 `github.com/prometheus/client_golang`）；对外协议版本与 WAL/Offset 磁盘格式保持 v1 兼容。