# GoMQ 架构设计

> 状态：v1.0 基线（S1 冻结）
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
│  internal/group (S5): Group Coordinator · Partition Ownership       │
│  internal/retry (S6): Retry Manager · DLQ Writer                    │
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
│   ├── broker/        # Broker 生命周期、Topic/Partition 注册表
│   ├── config/        # 默认值 + YAML + 环境变量 + 启动参数 + 校验
│   ├── model/         # Message / Topic / Partition / ConsumerGroup 领域类型与校验
│   ├── network/       # TCP Server、帧编解码、连接、请求分发
│   ├── storage/       # WAL/Segment/Index/Recovery、Topic 元数据、Offsets 日志
│   ├── group/         # Consumer Group 协调与 Partition 所有权（S5）
│   ├── retry/         # 重试调度与 DLQ 写入（S6）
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
| Goroutine | 每连接读/写循环、每分区 Writer、后台恢复/重试任务 | 每个 Goroutine 都有明确退出路径，由 Context 或连接关闭驱动 |
| Channel | 发布请求交给 Partition Writer、批量提交队列、关闭信号 | 用于传递所有权与任务；不把全部逻辑塞进 Channel |
| Mutex / RWMutex | Broker 状态、Topic 注册表、Group 状态、In-flight 表 | 保护短临界区；磁盘 IO 与网络 IO 不持锁（Topic 创建除外） |
| Atomic | 计数器、指标、状态快照 | 轻量计数与无锁读 |
| Context | 请求超时、优雅关闭、长轮询 FETCH | 取消信号向下传递，阻塞操作必须可中断 |
| Worker Pool | 后台重试、DLQ 写入等并发受限任务 | 避免无界 Goroutine |

并发原则：

- **同一 Partition 写入串行、跨 Partition 并行**。
- **同一 Consumer Group 的同一 Partition 同一时刻只有一个 Owner Consumer**；但该 Consumer 可持有有限数量（`consumer.max_inflight`）的在途消息。
- **不按最大 ACK 推进位点**：只提交连续水位（见消息生命周期文档）。
- 所有锁获取顺序固定：Broker → Topic/Partition → Group/In-flight，禁止反向持锁。

## 6. 生命周期与优雅关闭

### 6.1 Broker 状态机

```
New ──Start()──▶ Starting ──成功──▶ Running ──Shutdown()──▶ Stopping ──▶ Stopped
                      └──失败──▶ Stopped                                ▲
New ──Shutdown()──────────────────────────────────────────────────────────┘
```

- `Start`：创建必要目录 → 加载 Topic 元数据 → 校验/恢复各分区 WAL 与索引 → 恢复 Consumer Offsets → 进入 `Running`。S2 起网络监听由进程入口在 Broker 进入 `Running` 后创建并启动 `network.Server`，Broker 本身不直接持有 Listener；关闭时先 `Server.Shutdown` 停止接收连接并关闭现有连接，再 `Broker.Shutdown`。
- 启动任一步骤失败：不进入 `Running`，返回带上下文的错误，进程以非零码退出。

### 6.2 优雅关闭顺序

1. 停止接收新连接与新请求（关闭 Listener）。
2. 拒绝新的发布请求，等待在途请求完成或超时。
3. 刷新各 Partition Writer 缓冲区并 `fsync` 活跃 Segment。
4. 刷新 Consumer Offsets 日志。
5. 关闭日志文件、停止后台 Goroutine（等待 WaitGroup）。
6. 状态置为 `Stopped`，进程退出。

S1 阶段仅包含状态机与元数据落盘；S2 接入 TCP 服务与内存分区日志（`network.Server` 由进程入口启动并在 Broker 关闭前关闭）；S3 将分区日志替换为每分区独立 WAL Writer，`Broker.Shutdown` 通过关闭各 Topic/Partition 日志排空已接收追加请求、同步活动 Segment 与索引并关闭文件；S4 补齐启动恢复（扫描校验、最后 Segment 合法不完整尾部截断、索引重建与恢复耗时日志）；Consumer Offsets 与 `offsets.log` 在第 4 步由 S5 接入，关闭顺序在此冻结。

## 7. 错误模型

- 内部错误使用 `errors.Is/As` 可判定的哨兵错误或类型化错误，并携带上下文（topic、partition、offset、file、position）。
- 协议层错误映射为 [protocol.md](protocol.md) 中的状态码；未知内部错误统一返回 `INTERNAL_ERROR`，不回传堆栈或敏感路径。
- 存储层错误区分：参数/配置错误、非法的持久化状态（损坏）、临时 IO 错误。**磁盘写入或 `fsync` 失败绝不能向 Producer/Consumer 返回成功。** S3 中分区 WAL 写/刷盘失败后进入粘性失败状态（`ErrStorageFailed`），该批次及其后的写入均失败；Broker 以 `ErrStorageFailure` / `ErrMessageTooLarge` 暴露，协议层分别映射为 `STORAGE_ERROR` / `MESSAGE_TOO_LARGE`，不向客户端泄露内部路径。
- 启动恢复遇到不可自动修复的损坏时**快速失败**（fail fast），日志给出 topic、partition、Segment 文件与字节位置；只有最后一个 Segment 末尾物理不完整且从未确认的记录会被自动截断，完整记录 CRC 错误或中间损坏一律拒绝启动。
- 启动恢复日志记录每个分区的恢复耗时与修复统计（`recovery_duration`、`truncated_bytes`、`indexes_rebuilt`、`next_offset`），失败路径同样记录耗时与错误。

## 8. 可观测性

- 日志：`log/slog` 结构化输出，默认字段 `time/level/msg`，业务字段 `component`、`broker_id`、`topic`、`partition`、`offset`、`request_id`、`error`；高频消息路径禁止逐条 INFO 日志。
- 指标（S8）：发布/消费/失败计数、发布/消费耗时、活跃连接数、存储字节数、消费积压、重试次数、DLQ 数量。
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
- 未变更协议编码与依赖；`consumer_offsets/offsets.log` 与 Consumer 提交位点仍按计划在 S5 实现。