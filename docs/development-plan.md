# GoMQ v1.0 开发计划（进度驱动压缩版）

> 原则：**按进度门禁推进，不按自然周等待。** 当前阶段验收通过，下一天直接进入下一阶段；未通过则不进入下一阶段。
> 工作假设：每天 12 小时有效开发，每周 6 个开发日、休 1 天；计划单位是"开发日"而不是星期。

## 1. 目标与范围冻结

**v1.0 交付目标**：单节点 GoMQ Broker —— 基于 Go 的轻量级消息中间件，支持 TCP 自定义协议、Topic/Partition、WAL 持久化与崩溃恢复、Pull Consumer、Consumer Group（静态分配）、连续 ACK 位点、At-least-once 投递、Retry/DLQ、Prometheus 指标、HTTP 管理接口、Docker 部署、自动化测试与可复现 Benchmark。

**v1.0 明确不做**（冻结，不因时间富余而扩张）：

- 多节点集群、Raft、跨节点复制、多副本容灾、故障转移
- Exactly-once、事务消息
- 动态 Rebalance、延迟消息、消息压缩
- 消费者认证与授权、Web 管理控制台、Grafana 看板（仅暴露 Prometheus `/metrics`）
- 数据保留自动清理（v1.0 文档写明磁盘增长与手工清理方式）

**技术栈冻结**（不引入额外技术栈）：

| 类别 | 选型 | 说明 |
|---|---|---|
| 语言 | Go（标准库优先） | `net`、`bufio`、`encoding/binary`、`io`、`os`、`sync`、`context`、`flag`、`log/slog`、`net/http`、`testing` |
| 数据面协议 | TCP + 自定义长度前缀二进制帧 | 不引入 RPC/Protobuf 框架 |
| 控制面 | HTTP REST（标准库 `net/http`） | 不使用 gin 等 Web 框架 |
| 配置 | YAML | 唯一 YAML 依赖：`gopkg.in/yaml.v3`；支持环境变量/启动参数覆盖与校验 |
| 日志 | `log/slog` | 不使用 zap/logrus |
| 存储 | 自研 WAL + Segment + Sparse Index | 不引入数据库、消息队列客户端或存储引擎 |
| 监控 | `github.com/prometheus/client_golang` | 仅此一个监控依赖 |
| 测试 | 标准库 `testing`、`go test -race`、`go test -bench`、pprof | 不引入第三方测试框架 |
| 部署/CI | Docker、GitHub Actions | 不引入 K8s、Helm |

> 外部依赖只允许两个：`gopkg.in/yaml.v3` 与 `github.com/prometheus/client_golang`。新增任何依赖都视为违反范围冻结。

## 1.1 前置架构设计（S1 完成，S2 开始前必须冻结）

以下文档已作为 v1.0 正式基线写入 `docs/`，实现必须与其保持一致：

| 文档 | 内容 | 状态 |
|---|---|---|
| [architecture.md](architecture.md) | 分层结构、模块职责、数据流、并发模型、生命周期、错误模型、依赖约束 | 已完成 |
| [protocol.md](protocol.md) | TCP 帧格式、命令体、状态码、错误处理、HTTP 管理接口、兼容规则 | 已完成 |
| [storage.md](storage.md) | 磁盘布局、记录格式、Segment、稀疏索引、刷盘策略、恢复规则、Offsets 日志 | 已完成 |
| [message-lifecycle.md](message-lifecycle.md) | 消息状态机、In-flight 窗口与租约、Group 所有权、ACK/Offset 持久化、Retry/DLQ 崩溃窗口、Producer 超时语义 | 已完成 |
| [design-decisions.md](design-decisions.md) | D1～D17 决策记录与 Benchmark 标准化矩阵 | 已完成 |

前置设计必须回答的六个关键问题及结论：

1. **投递状态**：Stored → In-flight → Acked / RetryPending → Committed / DeadLettered；每个 `(Group, Topic, Partition)` 单独维护；每分区单 Owner + 有限 In-flight 窗口 + 可见性超时重投。
2. **ACK/Offset/WAL 关系**：乱序 ACK 只存内存，提交位点只按连续水位前进；水位前进时追加 `offsets.log` 并 `fsync` 后才响应。
3. **Retry/DLQ 崩溃窗口**：先写 DLQ 并持久化，再把原 Offset 视为确认；允许 DLQ 重复，不允许丢失；DLQ 消息带原始身份 Header。
4. **Topic/Partition 元数据**：`meta/topics.json` 原子写；先元数据后目录；日志 Offset 范围由扫描 WAL 得出；元数据缺失/损坏有明确规则。
5. **Producer 重复边界**：成功响应必须已持久化；超时结果不确定；v1 不按 MessageID 去重，MessageID 预留给业务幂等与后续幂等 Producer。
6. **Benchmark 标准化**：按 design-decisions D15 的矩阵执行（消息大小 × 并发 × 刷盘策略 × 批量大小；同时报告生产端响应延迟与消费端端到端延迟）。

## 1.2 可靠性测试随阶段推进

故障注入不再集中到 S7，各阶段同步完成对应可靠性测试，S7 负责综合验收：

| 阶段 | 同步可靠性测试 |
|---|---|
| S2 | TCP 断连、半包/粘包、畸形帧、超大帧、空闲超时 |
| S3 | WAL 写入失败、CRC 错误、Segment 滚动、索引重建 |
| S4 | `kill -9` 强制终止、尾部不完整、中间损坏、目录/元数据异常 |
| S5 | 乱序 ACK、消费者断连、租约超时、位点恢复、同 ClientID Fencing |
| S6 | 重试中断、DLQ 重复、消息顺序、DLQ 写入失败 |
| S7 | 6 类综合故障注入、`-race`、Goroutine 泄漏、pprof 分析 |

## 2. 进度驱动规则

1. **门禁制**：每个阶段有唯一硬门禁（见下表 G1～G8），门禁不过不进下一阶段。
2. **提前完成即提前推进**：门禁通过当天/次日上午直接开始下一阶段，不为凑周期而打磨。
3. **延期处理**：单阶段超预算 1 个开发日，立即启用第 5 节降级预案；不得用延长总工期掩盖延期。
4. **主干始终可运行**：每个阶段结束提交到 `main` 并打阶段标签（`stage-1` … `stage-8`），`go build ./... && go test ./...` 必须通过。
5. **卡住止损**：同一问题 2 小时无明确进展，写下假设、降级方案或查资料，禁止无效硬耗。
6. **进度看板**：以"已通过门禁数 / 8"与"实际消耗开发日 / 预算"双指标跟踪，每阶段结束更新本文件的状态列。

## 3. 阶段、预算与门禁

总预算：**22 个开发日完成 v1.0 + 2 个缓冲日 = 24 个开发日（约 4 周，按每周 6 个开发日）**；硬上限 5 周。

| 阶段 | 预算 | 核心工作 | 硬门禁（必须全部满足） |
|---|---|---|---|
| S1 骨架与规格冻结 | 1.5 天 | 五份架构设计文档冻结（architecture/protocol/storage/message-lifecycle/design-decisions）；Go Module、目录结构、YAML+env+flag 配置与校验、slog、Broker 生命周期（Start/优雅 Shutdown）、领域模型 Message/Topic/Partition/ConsumerGroup、错误模型、`meta/topics.json` 原子持久化与重启恢复、测试骨架 | **G1**：五份设计文档完成且与实现一致；Broker 可启动并在收到退出信号后刷盘关闭；非法配置启动即失败且报错明确；Topic 可创建且重启后恢复；`go vet`、`go test ./...`、`go test -race ./...` 通过 |
| S2 TCP 协议与内存收发 | 2.5 天 | 帧编解码（Magic/Version/FrameLen/RequestID/Command/Payload/CRC）、粘包拆包、最大帧限制、非法帧处理、超时与连接关闭；CONNECT/PUBLISH/FETCH/ACK/HEARTBEAT/PING/ERROR；内存 Partition Log、按 Key 路由、Pull 语义；最小 Go 客户端 SDK | **G2（Demo 1）**：两个独立客户端经 TCP 完成发布与拉取；半包、畸形帧、超大帧下 Broker 不崩溃；50 并发连接下 `go test -race` 通过；关闭后 Goroutine 数回到基线 |
| S3 WAL 存储引擎 | 3 天 | 二进制记录编解码（含 CRC32）、WAL 追加写、Segment 按大小滚动、**稀疏索引（Offset → File Position）**、每 Partition 独立写入单元（Channel 批量提交）、Sync 与 Batch Sync 刷盘策略、Segment 元数据 | **G3**：重启后可从磁盘读出全部历史消息；写满后正确滚动并可通过索引定位；损坏记录能被 CRC 发现；覆盖空 Key、最大消息、截断记录的单测通过 |
| S4 Recovery 与崩溃一致性 | 2.5 天 | 启动恢复流程：加载元数据 → 扫描 Segment → 校验记录 → 修复合法的不完整尾部 → 必要时重建索引 → 恢复 offsets；区分尾部不完整与中间损坏；元数据原子写入（临时文件 + rename + fsync） | **G4（Demo 2）**：写入过程中随机时刻 `kill -9` 连续 20 轮，重启后所有已确认消息可读且零丢失；不完整尾部自动截断；中间损坏明确拒绝启动并指出位置；输出恢复耗时记录 |
| S5 ACK、位点与 Consumer Group | 3 天 | ACK 状态跟踪（位图/区间）、乱序 ACK 下的连续提交位点、组进度持久化（offsets 日志 + 恢复）、Consumer Group 静态 Partition 分配、组间进度隔离、未 ACK 消息在消费者断开/重启后重投、Fetch 长轮询与在途上限 | **G5**：构造 ACK=1✓2✓3✗4✓5✓ 时提交位点停在 2；两个 Group 独立消费同一 Topic 互不影响；消费者断开后未 ACK 消息可被重投；Broker 重启后 offsets 正确恢复 |
| S6 Retry 与 DLQ | 2 天 | 消费失败上报、每分区顺序重试（最大 3 次、指数退避、最大退避可配）、超限转 DLQ 独立 Topic、DLQ 消息携带原 Topic/Partition/Offset/错误原因/重试次数、未 ACK 重投与重试的衔接 | **G6（Demo 3）**：毒消息重试 3 次后进入 DLQ 且元数据完整；正常消息顺序不被打乱；重启后未确认消息重新投递；阻塞式重试的取舍写入设计文档 |
| S7 并发、故障注入与性能修正 | 2.5 天 | 100 并发 Producer、多 Consumer 同时消费、并发发送与 ACK、Topic 并发访问、关闭时在途请求排空；Goroutine 泄漏检查；**6 类故障注入**（发送中断开、消费中退出、Broker 异常退出、日志尾部不完整、ACK 丢失、磁盘写失败）；pprof（CPU/Heap/Block/Mutex）定位并修复 | **G7**：`go test -race ./...` 全绿；无 Goroutine 泄漏；6 类故障注入全部通过并写入 `docs/testing.md`；至少完成 1 次 pprof 定位与优化记录 |
| S8 可观测性、部署与发布 | 3 天 | Prometheus 核心指标与 `/metrics`；HTTP 管理 API（health/brokers/topics/consumers/metrics）；多阶段 Dockerfile 与 docker-compose；GitHub Actions（vet + test -race + build）；Benchmark 套件（按 design-decisions D15 标准化矩阵：消息大小 × 并发 × 策略 × 批量，含生产端响应延迟与消费端端到端延迟）；README（英文技术风）、architecture/protocol/storage/design-decisions/testing/benchmark 文档、CHANGELOG、v1.0.0 Release | **G8**：`docker compose up` 后 Broker 可启动、客户端可收发；Benchmark 一键脚本可复现；CI 绿；总纲 24 项验收清单全部勾选；打 `v1.0.0` 标签并发布 |

**24 项验收清单与阶段映射**：

- 核心功能：Producer（S2）、Consumer（S2）、Topic/Partition（S2）、Consumer Group（S5）、ACK 与 Offset Commit（S5）、Retry 与 DLQ（S6）
- 底层能力：TCP 自定义协议（S2）、Goroutine 并发（S2/S7）、WAL（S3）、Segment 与 Index（S3）、崩溃恢复（S4）、批量读写（S3/S6）
- 工程质量：单元与集成测试（全程）、Race 检测（S7）、故障恢复测试（S4/S7）、Benchmark 报告（S8）、Prometheus 指标（S8）、Docker 部署（S8）
- 项目交付：README（S8）、架构设计（S8）、协议文档（S8）、存储设计（S8）、GitHub Actions（S8）、v1.0 Release（S8）

## 4. 压缩后的日历参考

| 开发日 | 内容 |
|---|---|
| D1 | S1（规格冻结、骨架、配置、日志、生命周期） |
| D2 | S1 收尾 + G1；开始 S2 帧协议 |
| D3–D4 | S2 收发闭环、客户端 SDK、Demo 1、G2 |
| D5–D7 | S3 记录编码、WAL、Segment、稀疏索引、G3 |
| D8–D10 | S4 恢复流程、原子元数据、`kill -9` 测试、G4 |
| D11–D13 | S5 ACK 状态、连续位点、消费组、重投、G5 |
| D14–D15 | S6 重试、退避、DLQ、Demo 3、G6 |
| D16–D18 | S7 并发、race、泄漏、故障注入、pprof、修复、G7 |
| D19–D21 | S8 指标、HTTP API、Docker、CI、Benchmark、文档、G8、`v1.0.0` |
| D22–D24 | 缓冲日：只用于修复 G4～G7 暴露的问题与发布收尾 |

## 5. 降级预案（按顺序启用，只砍外围不砍正确性）

当任一阶段超出预算 1 个开发日时，按以下顺序降级：

1. S8：缩减 HTTP 管理接口至 `health` / `topics` / `consumers` / `metrics`；Grafana 看板保持不做；文档合并精简，但架构、协议、存储、设计取舍四份必须保留。
2. S6：DLQ 元数据与重试计数保留，重试退避简化为分区内顺序 sleep；不引入全局延迟调度器。
3. S2：客户端 SDK 只保留同步 Send/Poll/Ack，批量与异步放到 v1.5。
4. S8：Benchmark 保留内存 / Sync / Batch Sync 三组核心数据，扩展场景后置。

**任何情况下不可削减**：S3 稀疏索引与 CRC、S4 崩溃恢复与 `kill -9` 测试、S5 乱序 ACK 连续位点与组间隔离、S7 race 检测与故障注入、可复现 Benchmark 数据、核心设计文档。

## 6. 已知陷阱（实现前先看）

- Write 成功 ≠ 持久化：必须正确使用 `File.Sync()`，Segment 创建与滚动时同步元数据。
- 不能按最大 ACK 推进提交位点：必须维护连续水位，否则未确认消息会被跳过。
- 不能把中间损坏的日志段简单截断后继续使用：尾部不完整可修复，中间损坏应明确失败或隔离。
- 重试不能跳过原消息提交后续 Offset：顺序消费下采用分区内阻塞重试并写明吞吐取舍。
- 优雅关闭顺序：停止接收新请求 → 排空在途请求 → 刷盘 → 提交 offsets → 退出。
- 高频路径禁止逐条 INFO 日志；日志字段保留 timestamp/level/component/topic/partition/offset/request_id/error。
- offsets 与元数据必须原子更新（临时文件 + rename + fsync 目录），否则恢复只在正常关闭下成立。

## 7. 状态跟踪

| 阶段 | 预算（开发日） | 实际（开发日） | 门禁 | 状态 |
|---|---:|---:|---|---|
| S1 骨架与规格冻结 | 1.5 | 1.5 | G1 | 已完成（通过） |
| S2 TCP 与内存收发 | 2.5 | — | G2 | 已完成（通过） |
| S3 WAL 存储引擎 | 3 | — | G3 | 已完成（通过） |
| S4 Recovery | 2.5 | — | G4 | 已完成（通过） |
| S5 ACK/位点/消费组 | 3 | — | G5 | 已完成（通过） |
| S6 Retry/DLQ | 2 | — | G6 | 已完成（通过） |
| S7 并发与可靠性 | 2.5 | — | G7 | 已完成（通过） |
| S8 可观测性与交付 | 3 | 3 | G8 | 已完成（通过） |
| 缓冲 | 2 | — | — | — |

## 7.1 验收记录

### S1 / G1（2026-12-28，通过）

- 设计文档：`architecture.md`、`protocol.md`、`storage.md`、`message-lifecycle.md`、`design-decisions.md` 已完成并与实现一致。
- 实现：`internal/config`（默认值、YAML 严格解析、`GOMQ_*` 环境变量、启动参数、聚合校验）、`internal/observability`（slog text/json）、`internal/model`、`internal/storage`（`meta/topics.json` 原子写入与校验）、`internal/broker`（生命周期状态机、CreateTopic、重启恢复）、`cmd/broker`（信号处理、优雅关闭）。
- 验证：`gofmt -l .` 无输出；`go vet ./...` 通过；`go test ./...` 全部通过；`go test -race ./...` 全部通过；`go build ./...` 通过。
- 行为验收：Broker 可启动并在收到退出信号后关闭（日志含 started/stopping/stopped）；非法配置或未知 YAML 字段启动失败并返回明确字段路径；Topic 可创建、元数据写入 `meta/topics.json`、目录按 `partition-<id>` 创建、重启后恢复；非法/重复 Topic 与取消 Context 被拒绝；元数据损坏时启动失败并置为 stopped。

### S2 / G2（2026-12-28，通过）

- 实现范围：`pkg/protocol`（18 字节帧头 + CRC32C、命令体编解码、状态码 0～21、严格尾随字节校验）、`internal/broker`（内存 Partition Log、FNV-1a/轮询路由、长轮询通知、S2 临时消费游标）、`internal/network`（`Server` 生命周期、最大连接数、CONNECT/Fencing、读写超时、畸形帧处理、批量 PUBLISH 逐条状态、FETCH/ACK/HEARTBEAT/PING/ERROR、NACK 返回 `NOT_IMPLEMENTED`）、`pkg/client`（同步 Go SDK：Dial/Ping/Heartbeat/Publish/Fetch/Ack/Close）、`cmd/gomqctl`（ping/publish/fetch CLI）、`cmd/broker`（Broker 启动后启动 TCP 服务，退出时先关闭 Server 再关闭 Broker）。
- G2 验收证据：
  - Demo 1：`TestDemo1TwoIndependentClients`（Producer 与 Consumer 两个独立 TCP 客户端完成发布/拉取/ACK）与 `TestPingPublishFetchEndToEnd`（`gomqctl` 独立进程路径）通过。
  - 半包/粘包/畸形帧/超大帧：`TestHalfPacketStickyFramesAndAbruptClose`、`TestMalformedFramesCloseConnectionWithoutCrashingBroker`（非法 Magic、未知版本、非法帧类型、CRC 错误、超大帧、客户端发送 Response 帧、半帧断开）后服务仍可正常发布与消费。
  - 并发与资源：`TestConcurrent50Clients`（50 个并发 TCP 客户端发布/拉取、Offset 全局唯一连续）在 `go test -race ./...` 下通过；`TestShutdownReturnsGoroutinesToBaseline` 验证关闭后 Goroutine 数回到基线（±2）。
  - 其他可靠性用例：批量 PUBLISH 部分成功与边界（1024B 允许、超限/保留 Header 前缀/49 个 Header/重复 Header/超长 MessageID 拒绝）、`FETCH` 帧长预算与 `MaxBytes` 软上限、长轮询唤醒/超时、空闲超时断连、最大连接数限制、同 ClientID Fencing、长轮询期间优雅关闭、`gomqctl` 参数与端到端行为。
- 阶段内临时语义（已写入 `protocol.md`，后续阶段替换）：分区日志仅内存（S3 替换 WAL，S4 接入恢复）；FETCH 按内存游标自动推进，无 Owner/在途集合/持久化位点（S5 替换）；NACK 返回 `NOT_IMPLEMENTED`（S6 实现）。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test ./...`、`go test -race ./...` 全部通过。

### S3 / G3（2026-12-28，通过）

- 实现范围：`internal/storage` 新增 Log Record v1 编解码（CRC32C/Castagnoli、空 Key、最大消息、截断与损坏分类）、Segment 滚动与 6 位连续编号、稀疏索引（`GMQI`）写入/校验/查找/原子重建、每 Partition 独立写 Actor（Channel 批量提交、`sync` 与 `batch` 组提交）、严格读路径（索引定位起点后顺序扫描并验证 CRC/Offset 连续）、粘性写失败语义；`internal/broker` 用磁盘 WAL 替换 S2 内存分区日志，Broker 启动打开既有分区日志、关闭排空并同步关闭文件，消息指纹/时间戳/Headers 与磁盘记录格式保持一致；`internal/network` 补充 `MESSAGE_TOO_LARGE` 与 `STORAGE_ERROR` 映射（不泄露内部路径）；`internal/storage/metadata.go` 包注释与阶段说明同步。
- G3 验收证据：
  - 重启后读出全部历史：`TestSegmentRollingSparseIndexAndRestart`（写入 30 条后关闭并重开，磁盘恢复 8 个 Segment 元数据与全部消息，追加 Offset 30 连续）、`TestBrokerRestartReadsPersistedHistory`（Broker 发布 3 条消息关闭重启后按 Offset 0..2 读出相同 ID/Key/Value/Headers/时间戳并继续分配 Offset 3）、`TestBrokerPersistsAcrossSegmentRolling`（40 条 250B 消息跨越多个 5KiB Segment，重启后全部读回且每段大小不超过上限）。
  - Segment 滚动与稀疏索引：30 条 100 字节记录写入 400 字节 Segment 产生 8 个连续编号段，验证每段大小、Base/Last Offset、RecordCount 与 `.log` 大小一致，`.idx` 首条为 `(BaseOffset, 0)` 且条目数少于记录数（稀疏）；通过索引定位跨段读取 Offset 19/27/29 与预算软上限；`TestSparseIndexRebuildOnOpen` 覆盖索引缺失、乱码、错误位置映射、尾部撕裂四类损坏在打开时按日志重建为规范索引。
  - 损坏记录 CRC 识别与启动失败：`TestRecordDecodeDetectsCorruption`（值字节/CRC 翻转命中 `ErrCRCMismatch`，Magic/Version/Flags/Length 越界命中 `ErrCorruptRecord`）、`TestOpenFailsOnCorruptedStorage`（Segment 内 CRC 错、坏 Magic、尾部截断、Offset 跳号、Segment 缺号、非法文件名均启动失败并包含段文件与字节位置）。
  - 单测边界：`TestRecordRoundTrip`（空 Key/空 Value、最大 64 个 Header、最大 MessageID 256B）、`TestRecordMaxMessageBoundary`（载荷恰好 `max_message_size` 可解码，超出被拒）、`TestRecordTruncatedEveryPrefix`（每个前缀长度均判定 `ErrIncompleteRecord`）、`TestReadRecordStream`（多记录流、截断前缀/正文、流中坏 Magic）。
  - 失败注入与刷盘策略：`TestWALWriteFailureIsSticky`（日志写入失败不推进高水位、不返回成功、后续写入粘性失败且不触碰日志）、`TestSyncFailureDoesNotAckAppend`（`fsync` 失败同样不确认并粘性失败）、`TestSegmentCreationSyncFailureCleansUpFiles`（目录/索引头同步失败清理新建文件且重启空分区可用）、`TestIndexWriteFailureIsSticky`；`TestSyncAndBatchGroupCommitPolicies` 验证 `sync` 每请求一次日志 fsync、`batch` 满批仅一次组提交 fsync、单请求等待 `storage.flush_interval` 后刷盘；`TestConcurrentAppendAndRead` 在并发写入与持续读取下 Offset 连续且无数据竞争。
  - 协议映射与兼容：`TestStatusForStorageErrors` 验证 `ErrStorageFailure → STORAGE_ERROR`、`ErrMessageTooLarge → MESSAGE_TOO_LARGE`；S2 全部网络/客户端/CLI 测试继续通过。
- 实现语义补充（已写入 `storage.md` / `architecture.md` / `protocol.md`）：`batch` 策略下由每分区单写 Actor 按 `producer.batch_size` 或 `storage.flush_interval` 组提交，满批可立即提交，单请求等待至多 `flush_interval` 后刷盘；滚动时先同步关闭旧 Segment 的 `.log` 与 `.idx`，再创建新 Segment、同步目录并写入首条记录；写入/刷盘失败后分区进入粘性失败状态，该批及后续请求均失败且不推进高水位，失败批次不对外可见。S3 打开既有分区为 clean open（扫描校验全部记录、连续 Offset 与索引并重建损坏索引），最后 Segment 合法不完整尾部截断、`kill -9` 恢复与中间损坏区分在 S4 实现；FETCH 进程内自动推进游标与 NACK `NOT_IMPLEMENTED` 临时语义保留至 S5/S6。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test ./...`、`go test -race ./...` 全部通过。

### S4 / G4（2026-12-29，通过）

- 实现范围：`internal/storage` 恢复流程改造——扫描每个 Segment 时区分最后一个 Segment 的合法不完整尾部（完整前缀 `Length` 合法但正文/CRC 被截断，或末尾剩余字节不足固定前缀且已出现的 Magic/Version/Flags 合法）与其他损坏；仅对最后一个 Segment 的合法尾部执行 `Truncate` + `fsync` 并继续校验/重建索引，其余情况（完整记录 CRC 错误、非法 Length、坏 Magic/Version/Flags、中间损坏、非最后 Segment 不完整、Segment 缺号等）fail fast 且错误包含 Segment 文件名与字节位置。恢复后重建 Segment 元数据、`nextOffset`/高水位，截断后允许从连续 Offset 继续追加；增加 `topic`/`partition`/`logger` 恢复上下文与结构化恢复日志（成功 `partition log recovered`、失败 `partition log recovery failed`、`recovery_duration`、`truncated_bytes`、`indexes_rebuilt`、`records`、`segments`、`next_offset`）。`internal/broker` 启动时传入恢复上下文，`broker started` 记录整体 `recovery_duration`，损坏数据拒绝启动并把状态置为 `Stopped`。
- G4 验收证据：
  - `kill -9` 20 轮零丢失：`tests/recovery/TestKill9RecoveryTwentyRounds` 启动真实 Broker + TCP Server 子进程，Producer 持续发布并在首条 ACK 后随机延迟 8～37ms 强制终止进程（`os.Process.Kill`，Unix 为 `SIGKILL`，Windows 为 `TerminateProcess`），同一数据目录重启并通过 TCP 拉取累计全部已确认消息；每轮均验证 Offset 从 0 连续、无重复、Value 与 MessageID 一致且所有已确认消息存在。最近一次本地运行 20 轮累计确认 253 条消息（每轮均有确认，具体条数随随机终止时刻变化）。
  - 尾部截断与索引重建：`TestRecoveryTruncatesIncompleteLastTailAndRebuildsIndex` 构造 3 条记录后截断最后记录，验证文件被截断到 200 字节、仅保留 Offset 0/1、高水位/nextOffset=2、指向被截断记录的索引条目触发原子重建（`indexes_rebuilt=1`、`truncated_bytes=83`）、恢复日志字段完整且继续发布得到 Offset 2；`TestRecoveryHandlesTornPrefixesAndEmptyLastSegment` 覆盖合法部分前缀（5 字节）、不足 4 字节前缀、整个 Segment 仅有一条撕裂记录时截断为空并接受首条新记录；`TestRecoveryCleansTemporaryIndexFiles` 确认重建不遗留临时文件。
  - 损坏 fail fast 与定位：`TestRecoveryFailsFastOnCorruptionAtTailOrMiddle` 覆盖部分前缀坏 Magic、坏 Version、完整记录 CRC 错误（禁止截断）、中间记录损坏且其后仍有完整记录、末尾 Length 超过上限、非最后 Segment 尾部不完整（拒绝修复且报 `byte 300`）；`TestOpenFailsOnCorruptedStorage` 继续覆盖 CRC 错、坏 Magic、非法 Length、Offset 跳号、Segment 缺号与非法文件名；`TestBrokerStartFailsFastOnCorruptMiddleSegment` 验证 Broker 启动返回 `ErrCorruptStorage + ErrCRCMismatch`、错误与日志包含 `000001.log`/`byte 0`、状态转为 `Stopped` 且损坏文件未被修改。
  - 恢复耗时日志：`TestRecoveryTruncatesIncompleteLastTailAndRebuildsIndex` 与 `TestRecoveryFailsFastOnCorruptionAtTailOrMiddle` 校验成功/失败日志均含 `recovery_duration=`；`TestBrokerRecoveryRepairsTornTailAndLogsDuration` 验证 `partition log recovered`、`truncated_bytes`、`broker started` 的 `recovery_duration` 与截断后 Broker 继续发布/读取。
  - 既有回归：S1～S3 的配置、协议、网络、客户端、CLI、WAL/索引与 Broker 测试全部保持通过；`tests/recovery` 与全量 `-race` 通过。
- 阶段边界：S4 的“恢复 offsets”指分区日志 `nextOffset`/高水位与 Offset 分配连续性；`consumer_offsets/offsets.log` 与 Consumer 提交位点仍按 `storage.md` 在 S5 实现，S2 临时 FETCH 游标/NACK 语义保留至 S5/S6。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过。

### S5 / G5（2026-12-29，通过）

- 实现范围：`internal/storage/offsets.go` 实现 `consumer_offsets/offsets.log` 的 `GMQO` v1 记录编解码（Group/Topic/Partition 校验、CRC32C）、顺序恢复与同 Key 位点回退拒绝、合法不完整尾部截断并 `fsync`、`Append` 追加后 `fsync` 成功才更新内存位点（写/同步失败回滚文件并进入粘性失败）、`Lookup`/`Entries`/`Close`；`internal/broker/consumer.go` 实现每 `(Group, Topic, Partition)` 独立状态：首 FETCH 声明 Owner、同 ClientID Fencing 转移、连接断开/空闲超时释放、有限 In-flight 窗口与固定可见性截止时间、乱序 ACK 连续水位、Batch ACK 整体校验、仅连续水位前进时追加并 `fsync` offsets 后返回新 `CommittedOffset`、`Heartbeat` 续期会话租约但不延长单条消息可见性；`Broker.Start` 校验恢复位点引用的 Topic/Partition 存在且 `CommittedOffset <=` 分区高水位，失败时关闭已打开资源并 fail fast，`Shutdown` 关闭 offsets 日志；`internal/network` 为每连接分配 sessionID 并在 CONNECT 绑定 ClientID（同 ClientID Fencing 接管所有权）、FETCH/ACK/HEARTBEAT 传播会话身份、连接清理释放所有权，补充 `PARTITION_OWNED_BY_OTHER`/`NOT_PARTITION_OWNER` 状态映射；`pkg/client`、`gomqctl` 与 S2～S4 既有测试按“FETCH 不自动提交、ACK 推进位点”新语义适配；NACK 保持 `NOT_IMPLEMENTED` 留待 S6。
- G5 验收证据：
  - 乱序 ACK 连续水位：`TestConsumerOutOfOrderAckAndContiguousCommittedWatermark` 在 5 条消息上对 offset `0✓ 1✓ 2✗ 3✓ 4✓` 执行 ACK，提交位点停在 2（下一条待确认），重复 ACK 幂等，补齐 offset 2 后一次推进到 5 且 `offsets.log` 持久化为 5；`TestConsumerNetworkOutOfOrderAckAndGroupIsolation` 通过真实 TCP 客户端复现同一乱序 ACK 流程并返回 `CommittedOffset=2`，后续补齐推进到 5。
  - 两个 Group 独立消费同一 Topic：`TestFetchGroupsAreIsolated`（g1 未 ACK、g2 提交到 3 互不影响）与 `TestConsumerNetworkOutOfOrderAckAndGroupIsolation`（group-a 停在 2、group-b 推进到 5，互不影响且另一会话同组访问返回 `PARTITION_OWNED_BY_OTHER` / `NOT_PARTITION_OWNER`）。
  - 消费者断开后未 ACK 消息重投：`TestConsumerOwnershipHeartbeatAndSessionRelease`（A 提交 offset 0 后 `ReleaseSession`，保留 committed=1，B 重投 1..3 并提交到 4）、`TestConsumerIdleOwnershipExpires`（空闲超过 `session_timeout` 释放所有权并重投）、`TestConsumerSameClientIDAttachTransfersOwnership`（同 ClientID 新会话接管并丢弃旧 In-flight/未提交乱序 ACK，重投 0..2）；`TestConsumerNetworkDisconnectReleasesOwnershipAndRedelivers` 关闭真实 TCP 连接后验证 session/connection 回收，B 从 committed=1 重投 offset 1、2；`TestConsumerNetworkFencingTransfersOwnership` 验证同 ClientID 重连 Fencing 关闭旧连接并接管所有权。
  - Broker 重启后 offsets 正确恢复：`TestConsumerOffsetsPersistAcrossRestart` 提交 offset 0、1（committed=2）后关闭并重启 Broker，新实例只投递 offset 2、HighWatermark=3，随后 ACK 推进到 3；`TestConsumerOffsetsStartupValidationAndTailRepair` 覆盖启动时拒绝位点超过高水位、引用未知 Topic、引用未知 Partition、CRC 损坏（均 fail fast 且状态为 `Stopped`）以及合法不完整尾部截断修复后从原提交位点继续。
  - 窗口/租约/存储失败：`TestConsumerInFlightWindowFullReturnsImmediately`（窗口满立即 `OK Count=0`、ACK 乱序释放窗口后跳过 In-flight 继续投递）、`TestConsumerVisibilityTimeoutRedelivery` 与 `TestConsumerNetworkVisibilityRedelivery`（可见性到期重投）、`TestConsumerLongPollWakesOnVisibilityExpiry`（长轮询按最近可见性到期唤醒）、`TestConsumerOwnershipHeartbeatAndSessionRelease`（心跳超过 `session_timeout` 仍保活所有权，但不延长 300ms 可见性截止时间，到期后重投）、`TestConsumerAckStorageFailureKeepsState`（offsets 日志不可写返回 `ErrStorageFailure` 且内存 committed/in-flight 状态不变）、`TestOffsetsLogAppendFailureIsStickyAndTransactional`（写/同步失败不更新内存位点、回滚文件、后续追加粘性失败、重开恢复旧位点）。
  - 存储格式与恢复单测：`TestOffsetRecordRoundTripAndValidation`（正常/最大 Group+Topic/保留 Topic 名往返、非法字段拒绝、每个截断前缀判定 `ErrIncompleteRecord`、坏 Magic/Version/Reserved/Length/CRC/长度不一致判定 `ErrCorruptRecord`）、`TestOffsetsLogAppendReopenAndLatest`（多次追加同 Key 取最新、相同位点允许、重开恢复、关闭后拒绝写入）、`TestOffsetsLogRecoveryClassification`（合法不完整尾部截断并继续追加、坏前缀/CRC 损坏不截断、位点回退报损坏与字节位置、非法长度、空文件）、`TestOffsetsLogReadHelpers`。
  - 既有回归与强杀恢复：S1～S4 全部测试适配后通过；`tests/recovery` 20 轮真实 Broker 子进程强制终止恢复流程在每轮恢复校验中按 S5 语义 ACK 读取后继续通过。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过。
- 阶段边界：NACK、重试、指数退避与 DLQ 在 S6 实现（本记录为 S5 时点状态）；HTTP 管理接口与 Prometheus 指标在 S8 实现。

### S6 / G6（2026-12-30，通过）

- 实现范围：`internal/broker/retry.go` 新增 `Broker.Nack`、`NackOutcome`、指数退避 `min(initial_backoff × 2^(n-1), max_backoff)`（`RetryAfterMs` 向上取整并防溢出）与每 `(Group, Topic, Partition)` 按 Offset 记录的 RetryPending/Attempt 内存状态；第 n 次 NACK（含本次）且 `n <= retry.max_retries` 时转入 RetryPending 并持久化返回 `RetryAfterMs`，`n > max_retries` 时先构造并写入 `__dlq.<topic>`（首次自动创建，Partition 数与原 Topic 一致、沿用原 Partition ID，经 `meta/topics.json` 原子落盘与失败回滚；沿用原分区刷盘策略），DLQ 记录复制 Key/Value/MessageID、Timestamp 为 DLQ 写入时间、过滤原 `gomq-` Header 并附加 9 个 `gomq-dlq-*` 元数据 Header，DLQ 写入成功后才追加 `offsets.log` 提交原 Offset；DLQ/offsets/读取失败均返回 `ErrStorageFailure` 且不修改内存状态（允许后续重投产生重复 DLQ，不丢失原消息）。`internal/broker/consumer.go` 的 `consumerState` 增加 `retries` 并纳入会话释放/空闲超时/Fencing 清理；存在 RetryPending 时 FETCH 暂停新消息，未到退避返回等待期限由长轮询唤醒，到期只重投待重试集合中 Offset 最小的一条并携带 `Attempt`；ACK 成功后清除对应 RetryPending；`model.Message.Attempt` 传递投递 Attempt 且不写入 WAL。`internal/broker/broker.go` 抽取 `createTopicLocked` 复用用户 Topic 与 DLQ Topic 创建。`internal/network` 落地 NACK 处理/校验/编码与状态映射（非 Owner `NOT_PARTITION_OWNER`、不在途 `INVALID_ACK_OFFSET`、错误信息超过 512 字节 `INVALID_REQUEST`、DLQ/offset 失败 `STORAGE_ERROR`），FETCH 返回真实 Attempt；`pkg/client` 新增同步 `Nack` 与 `NackResult`。
- G6 验收证据（Demo 3，自动化）：
  - 毒消息重试 3 次后进入 DLQ 且元数据完整：`TestNackRetryBackoffThenDLQAndOrdering` 配置 `max_retries=3`、`initial=120ms`、`max=300ms`，首次投递 `Attempt=0`，4 次 NACK 依次得到 `Attempt/RetryAfterMs/WillRetry/DeadLettered/CommittedOffset` = `1/120/true/false/0`、`2/240/true/false/0`、`3/300/true/false/0`、`4/0/false/true/1`（3 次重试后第 4 次失败转 DLQ，累计失败次数 `gomq-dlq-attempts=4`）；断言 DLQ Topic `__dlq.orders` 与原 Topic 同为 2 个分区、消息落在原 partition 1、ID/Key/Value 复制、Timestamp 为 DLQ 写入时间，且 `gomq-dlq-original-topic=orders`、`original-partition=1`、`original-offset=0`、`original-timestamp` 等于原消息 Unix 毫秒、`original-message-id=poison-id`、`-group=g`、`-error=disk full final`、`-attempts=4`、`-failed-at` 等于 DLQ 消息 Timestamp，原用户 Header `trace` 保留、原 `gomq-injected` 被过滤；`TestConsumerNetworkNackRetryAndDLQ` 通过真实 TCP SDK 复现 `NACK → 退避后重投 Attempt=1 → NACK → DLQ → 继续消费正常消息`，校验 DLQ Header 与非 Owner/失效 Offset 状态码。
  - 正常消息顺序不被打乱与阻塞式重试：`TestNackRetryBackoffThenDLQAndOrdering` 在毒消息 backoff 期间立即 FETCH 返回空（即使 offset 1、2 已存在且可投递），长轮询约 120ms 后仅返回毒消息 `Attempt=1` 而不返回正常消息；毒消息 DLQ 后正常消息 offset 1、2 以 `Attempt=0` 升序投递并 ACK 提交到 3。`TestNackValidationOwnershipAndOutOfOrderRetry` 验证乱序 NACK 非头 Offset 时记录独立重试项、重复 NACK 非法、重投仅返回该 Offset `Attempt=1`，ACK 连续水位后清除 RetryPending 与 In-flight。`TestRetryBackoffCalculation` 验证退避 20ms→40ms→50ms（上限）及大 Attempt 不溢出。
  - 重启/中断后未确认消息重新投递：`TestNackRetryStateResetOnReleaseFencingAndRestart/release_and_fencing_reset_attempt_to_initial_delivery` 验证 NACK 进入 500ms 退避后释放会话/同 ClientID Fencing 均清空 RetryPending，下一次 FETCH 立即按 `Attempt=0` 重投；`/restart_redelivers_unacknowledged_retry_with_attempt_reset` 验证 NACK 后优雅关闭并重启 Broker，未提交 offset 0、1 以 `Attempt=0` 重投、CommittedOffset=0、HighWatermark=2（所有权/In-flight/Retry 均为内存状态，提交位点不回退）。
  - 故障窗口与 DLQ 失败语义：`TestNackDLQCreationFailureKeepsStateAndRetries` 通过占用 `__dlq.orders` 路径使 DLQ Topic 创建失败，NACK 返回 `ErrStorageFailure`、Topic 未注册且 `meta/topics.json` 回滚、原 Offset 仍在 In-flight、committed/offsets.log 不变，清除阻塞后再次 NACK 成功转入 DLQ 并提交 offset 0；`TestNackExistingDLQWriteFailureKeepsState` 关闭已存在 DLQ 分区日志模拟写失败，g2 的 NACK 返回 `ErrStorageFailure` 且状态/位点/DLQ 条数保持；`TestNackOffsetsFailureAfterDLQAllowsDuplicate` 在 DLQ 写入后关闭 offsets 日志模拟崩溃窗口 [1]→[2]，NACK 返回 `ErrStorageFailure` 且内存状态不变、DLQ 已有 1 条，重开 offsets 日志再次 NACK 成功并产生第 2 条 DLQ（元数据原 offset/attempts/group/error 一致，`CommittedOffset=1` 仅推进一次）；`TestNackValidationOwnershipAndOutOfOrderRetry` 与 `TestHandshakeAndCommandState` 覆盖参数/所有权/超大错误信息校验。
  - 客户端与协议：`TestClientNackRoundTrip`（NACK 请求字段编码与响应结果解码）、`TestClientValidatesArgumentsBeforeNetwork`（超长错误信息本地拒绝）、`TestConsumerNetworkNackRetryAndDLQ`（SDK Nack + 真实 TCP 重试/DLQ/状态码）通过。
  - 设计取舍与崩溃窗口写入文档：`design-decisions.md` D9 增补 S6 实现说明（内存重试状态、无后台调度 Goroutine、最小 Offset 优先与 Head-of-line 阻塞代价、DLQ 先写后提交、允许重复），`message-lifecycle.md` 第 4/6/9 节与 `protocol.md` NACK 语义同步；锁顺序调整为 `b.mu → consumerMu → 分区内部锁`，DLQ Topic 创建在释放 `consumerMu` 后执行并复核状态。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过。
- 阶段边界：S6 不引入后台重试 Worker、全局延迟队列或额外外部依赖；S7 负责综合并发/故障注入/Race/Goroutine 泄漏验收，S8 实现 HTTP 管理接口与 Prometheus 指标。

### S7 / G7（2026-12-30，通过）

- 实现范围：`internal/network` 收敛优雅关闭语义——连接级 `inflight` 在 `Server.mu` 下登记；`Server.Shutdown` 停止接收新连接/新请求、取消 server 长轮询 Context 以快速中断阻塞 FETCH、立即关闭空闲连接；已进入处理器的 PUBLISH/ACK/NACK 使用独立连接 Context 完成并写回响应后再关闭连接，连接读循环看到关闭标志退出并释放会话；`handleFetch` 使用 `context.AfterFunc` 合并服务关闭信号。新增 100 并发 TCP Producer（500 条消息）、同 Group 4 Consumer 并发消费 4 Partition、Producer/Consumer 同 Topic 并发发布与 ACK、关闭时在途 100 条批量 PUBLISH 排空、并发 Topic 创建/访问、显式 ACK 丢失/幂等重试、发送中断开半帧丢弃测试；Broker 增加发布存储失败不推进高水位/不关闭通知通道测试。`internal/storage` 依据 pprof 优化读路径：`lookupIndexPosition` 改为 16 字节栈缓冲 `ReadAt` 二分查找，`PartitionLog.Read` 使用 `sync.Pool` 复用 64 KiB `bufio.Reader` 并按可读范围预分配输出切片；新增 `BenchmarkPartitionLogReadSequential` 作为可复现性能基线。
- G7 验收证据（详见 [testing.md](testing.md)）：
  - Race 全绿：`go test -race -count=1 ./...` 全部包通过；S7 新增并发/故障测试在 `-race` 下重复 3 轮通过。
  - 无 Goroutine 泄漏：`TestConcurrent100ProducersAndGoroutineLeak` 在 100 并发 Producer + 消费者批量校验后关闭连接、Server 与 Broker，活动连接/会话归零，Goroutine 数在 3s 内回到测试前基线 +2 以内；既有 `TestShutdownReturnsGoroutinesToBaseline` 继续通过。
  - 关闭时在途请求排空：`TestShutdownDrainsInFlightPublish` 在服务端已进入 100 条批量 PUBLISH 处理器后调用 `Server.Shutdown`，批次全部持久化并返回 Offset `0..99` 的 `OK` 结果，连接随后关闭，Broker 仍可读出 100 条；长轮询关闭仍快速返回（`TestShutdownWhileLongPoll`）。
  - 六类故障注入全部通过（`testing.md` 第 3 节矩阵）：发送中断开 `TestFaultInjectionSendDisconnect`；消费中退出 `TestConsumerNetworkDisconnectReleasesOwnershipAndRedelivers`；Broker 异常退出 `tests/recovery/TestKill9RecoveryTwentyRounds`（20 轮真实子进程强杀）；日志尾部不完整 `TestRecoveryTruncatesIncompleteLastTailAndRebuildsIndex` 等；ACK 丢失 `TestFaultInjectionACKLost`；磁盘写失败 `TestWALWriteFailureIsSticky` / `TestSyncFailureDoesNotAckAppend` / `TestPublishStorageFailureDoesNotAdvanceHighWatermark` 等。
  - 并发场景：100 并发 Producer Offset 唯一连续且消费者逐条校验；4 Consumer 并发消费 4 Partition 提交位点各自 30/30；同 Topic 并发发布/ACK 200 条有序无重复；并发 Topic 创建唯一 Topic 24 个、重复创建竞争仅 1 个成功、并发发布 Offset 连续；`TestConcurrentTopicCreateAndAccess` 在 `-race` 重复 3 轮通过。
  - pprof 定位与优化：`BenchmarkPartitionLogReadSequential`（2s）优化前 `~1.81–2.09 ms/op`、`260,628 B/op`、`424 allocs/op`；Heap Profile 显示约 53.6% 累计分配来自整索引读取解析、23.7% 来自每次读新建 64 KiB `bufio.Reader`。优化后 Heap 降至 `34,180–34,572 B/op`（约 -86.6%）、`415–417 allocs/op`，耗时 `1.88–2.01 ms/op` 基本持平；CPU Profile 显示剩余热点为小批量 FETCH 打开/关闭 Segment 与索引文件的系统调用（`runtime.cgocall` 约 91%，`os.OpenFile` 约 55.9%），记录为 S8 后续优化项；Block/Mutex Profile 确认消费/发布并发下等待主要来自 WAL 组提交响应 Channel，无异常锁竞争或死锁。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过。
- 阶段边界：S7 不新增外部依赖；Prometheus 指标、HTTP 管理接口、Docker/CI、标准 Benchmark 套件与 v1.0 发布留待 S8；读路径只读文件句柄缓存等系统调用级优化不在 S7 扩大范围。

### S8 / G8（2026-12-30，通过）

- 实现范围：`internal/observability/metrics.go` 独立 Prometheus Registry 与核心指标/延迟直方图/JSON 快照/nil-safe；Broker 在 Publish/Fetch/Ack/Nack 与生命周期中记录发布/消费/失败/重试/DLQ 计数、延迟、storage bytes 和 consumer lag；`internal/broker/stats.go` 提供实时 `RuntimeStats` 与合并持久化位点/内存会话的 `ConsumerGroups()`；`internal/network` 更新活跃连接/会话 gauge；`internal/storage.PartitionLog.TotalSize()` 汇总分区日志大小。`internal/httpapi` 用标准库 `net/http` 实现 health/brokers/topics/consumers/metrics 管理端点（严格 JSON、统一错误体、201/400/404/409/503 语义）及优雅启停；`cmd/broker` 装配 HTTP API 与独立 Prometheus `/metrics` Server，并按 HTTP → Prometheus → TCP → Broker 顺序关闭，启动失败逐级回滚。`pkg/client` 新增批量 `PublishBatch`。`cmd/benchmark` 实现 D15 全矩阵基准、跨平台进程 CPU/IO/RSS 采集、JSON/Markdown 报告与 PowerShell/Bash 一键脚本；多阶段非 root `Dockerfile`、`docker-compose.yml`（loopback 绑定、healthcheck、宿主端口环境变量覆盖）、`.dockerignore`、`.github/workflows/ci.yml`；`README.md`、`CHANGELOG.md`、`api/openapi.yaml`、`docs/benchmark.md` 与原始结果 JSON；版本升级为 `v1.0.0`。
- G8 验收证据：
  - **自动化验证**：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过；新增 `metrics_test.go`、`httpapi/server_test.go` 与 `cmd/broker` 真实进程 HTTP+TCP+Prometheus 集成测试（含 `metrics.enabled=false` 不监听 Prometheus 端口）。
  - **HTTP 管理 API 与 Prometheus**：`GET /api/v1/health` 正常返回 200、未运行返回 503 统一错误；`POST /api/v1/topics` 成功 201、重复 409、未知字段/非法参数 400；列表/详情/404、`/api/v1/consumers` 与 `/api/v1/metrics` 返回真实聚合值；独立 `/metrics` 输出 `gomq_messages_published_total`、`gomq_storage_bytes`、`gomq_active_connections` 等 Prometheus 文本及 Go 运行时指标。
  - **Docker Compose 实测**：Docker Desktop 29.7.2 / Compose v5.3.1；镜像 `gomq:v1.0.0` 多阶段构建成功；容器以非 root `uid=10001(gomq)` 运行并达到 `healthy`。本机 8080 已被 Java 进程占用，使用 `GOMQ_TCP_PORT=19092`、`GOMQ_HTTP_PORT=18080`、`GOMQ_METRICS_PORT=19090` 覆盖宿主端口后：HTTP 创建 `order.created`（3 分区），容器内 `gomqctl` 发布并 FETCH 到 `compose-hello`，`/api/v1/metrics` 返回 `messages_published_total=1`、`storage_bytes=65`、`consumer_lag=1`，`/metrics` 返回对应序列；`docker compose restart gomq` 后健康检查恢复且未提交消息可再次 FETCH（卷持久化与恢复有效）；`docker compose down` 正常停止。README 已记录宿主端口覆盖方式。
  - **Benchmark**：`cmd/benchmark -duration 500ms -warmup 100ms -rounds 3` 完整运行 108 个矩阵单元（3 消息大小 × 4 并发 × 3 策略 × 3 批量），生成 `docs/benchmark.md` 与 `docs/benchmark-results.json`。参考环境为 Windows 11 / i5-13500H（12C16T）/ 16GB / KIOXIA NVMe；摘要：memory 基线 0.88～2.55 M msg/s；sync 受本机 fsync 延迟限制约 0.5～1.6 K msg/s；batch 组提交在并发 50～100、批量 50～100 时 100B～1KB 达约 8～23.5 K msg/s、10KB 达约 4.5～9.6 K msg/s（进程写吞吐最高约 94 MB/s）。`scripts/benchmark.ps1` 端到端冒烟（临时输出，20ms/1 轮）退出码 0 且产出完整 JSON/Markdown，随后已清理临时文件。
  - **CI 与发布**：`.github/workflows/ci.yml` 在 push main/tags v* 与 PR 上执行 gofmt 检查、`go vet`、`go build`、`go test -count=1 ./...`、`go test -race -count=1 ./...`，以及 `docker build`；首次推送到 `origin/main`（HEAD `1637a01`）触发的远程 Actions 运行 `52752773571` 已 `completed / success`，随后创建 `stage-8` 与 `v1.0.0` 标签并发布 GitHub Release。
- **总纲 24 项验收清单（v1.0.0 全部满足）**：
  - 核心功能：`[x]` Producer（TCP PUBLISH 单条/批量、持久化响应）；`[x]` Consumer（FETCH 长轮询、在途窗口、可见性重投）；`[x]` Topic/Partition（创建、元数据持久化、Key 哈希/轮询路由）；`[x]` Consumer Group（静态分配、组间隔离、同 ClientID Fencing）；`[x]` ACK 与 Offset Commit（乱序 ACK、连续水位、`offsets.log` 恢复）；`[x]` Retry 与 DLQ（NACK、指数退避、`__dlq.<topic>` 与元数据 Header）。
  - 底层能力：`[x]` TCP 自定义协议（长度前缀二进制帧、CRC32C、半包/粘包/畸形帧防护）；`[x]` Goroutine 并发（100 并发 Producer、并发 Topic/发布/消费、`-race` 通过）；`[x]` WAL（Log Record v1、CRC、粘性写失败语义）；`[x]` Segment 与 Index（滚动、稀疏索引、缺失/损坏原子重建）；`[x]` 崩溃恢复（`kill -9` 20 轮零丢失、合法尾部截断、中间损坏 fail fast 定位）；`[x]` 批量读写（批量 PUBLISH/ACK、`batch` 组提交、Benchmark 批量矩阵）。
  - 工程质量：`[x]` 单元与集成测试（协议/存储/网络/Broker/HTTP/客户端/真实进程）；`[x]` Race 检测（全包 `go test -race` 通过）；`[x]` 故障恢复测试（6 类故障注入与 20 轮强杀恢复）；`[x]` Benchmark 报告（`docs/benchmark.md` + 原始 JSON + 一键脚本）；`[x]` Prometheus 指标（核心计数/直方图/gauge + 独立 `/metrics`）；`[x]` Docker 部署（多阶段非 root 镜像、Compose healthcheck、真实收发与重启恢复实测）。
  - 项目交付：`[x]` README（英文技术文档，含架构/快速开始/配置/协议/语义/限制）；`[x]` 架构设计（`docs/architecture.md` 含 S8 落地）；`[x]` 协议文档（`docs/protocol.md` 含 TCP 帧与 HTTP API）；`[x]` 存储设计（`docs/storage.md`）；`[x]` GitHub Actions（CI 工作流）；`[x]` v1.0 Release（版本号 `v1.0.0`、标签与 GitHub Release）。
- 验证命令：`gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 全部通过；`docker compose up` + `gomqctl`/HTTP/Prometheus 实测通过；Benchmark 完整运行与脚本冒烟通过。
- 阶段边界：v1.0 冻结范围外能力（集群/复制、Exactly-once/事务、动态 Rebalance、认证/TLS、Web 控制台、自动保留清理）不实现，README 与 CHANGELOG 已明确列为后续版本范围。

## 8. 仓库与提交约定

- 主干分支：`main`，远程 `origin` → `https://github.com/LeinXbit/GoMQ.git`
- 每个阶段至少一次可运行提交，信息格式：`feat(stage-N): <summary>`；修复：`fix(...)`；文档：`docs(...)`；测试：`test(...)`
- 每阶段结束打标签：`stage-1` … `stage-8`；最终发布打 `v1.0.0`
- README 与文档不写入本机绝对路径、密钥或内部开发过程信息