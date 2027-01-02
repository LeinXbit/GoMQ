<p align="center">
  <img src="docs/assets/gomq-logo.svg" alt="GoMQ — 轻量级消息中间件" width="100%">
</p>

GoMQ 是一个用 Go 从零实现的**单节点轻量级消息中间件**。它把一条消息从 Producer 发出、写入磁盘、被 Consumer 拉取、确认，到失败重试与进入死信队列的全链路，做得清晰、可解释、可验证。

项目刻意保持小而可读：外部依赖只有 `gopkg.in/yaml.v3`（配置解析）和 `github.com/prometheus/client_golang`（指标暴露），其余能力均基于 Go 标准库实现——自定义 TCP 二进制协议、WAL 存储引擎、稀疏索引、崩溃恢复、消费组与位点管理、重试与 DLQ、HTTP 管理 API、Go SDK、CLI 与基准测试工具。

## 核心特性

- **TCP 数据面**：长度前缀二进制帧、CRC32C 校验、严格的帧解析与请求/响应关联。
- **Topic 与 Partition**：按 Key 哈希或轮询选择分区，单分区内严格有序。
- **持久化存储**：每分区独立 WAL、滚动 Segment、稀疏 Offset 索引、记录级 CRC 与 `sync` / 组提交 `batch` 两种刷盘策略。
- **崩溃恢复**：启动时顺序校验日志；只修复最后一个 Segment 的合法不完整尾部；中间损坏或完整记录 CRC 错误快速失败，不静默跳过。
- **消费组与可靠投递**：静态分区所有权、In-flight 窗口与可见性租约、乱序 ACK 暂存、连续水位提交、会话 Fencing。
- **重试与死信队列**：失败 NACK 后按分区有序退避重试；超过重试上限后写入 `__dlq.<topic>`，再提交原 Offset。
- **可观测性**：专用端口暴露 Prometheus 指标；`slog` 结构化日志；标签基数有界，空闲内存状态自动回收。
- **控制面与交付**：标准库 HTTP 管理 API、Go SDK、`gomqctl`、多阶段 Dockerfile、Docker Compose、CI 与可复现 Benchmark。

## 架构设计

### 分层结构

```text
┌─────────────────────────────────────────────────────────────────────┐
│                            客户端层                                 │
│    pkg/client（Producer / Consumer SDK）    cmd/gomqctl（CLI）       │
└───────────────┬──────────────────────────────────┬──────────────────┘
                │ TCP 数据面（二进制帧）             │ HTTP 控制面（REST）
                ▼                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                            网络层                                   │
│  internal/network：TCP Server · 帧编解码 · 连接 · 请求分发          │
│  internal/httpapi：健康检查、Topic、消费组、指标快照（net/http）    │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                           Broker 层                                 │
│  internal/broker：生命周期 · Topic/Partition 注册表 · 发布/拉取      │
│  consumer.go：消费状态 · Owner 租约 · In-flight · ACK 连续水位       │
│  retry.go：重试状态 · 指数退避 · DLQ 写入                            │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                            消息层                                   │
│  分区追加/读取 · 高水位 · In-flight 跟踪 · 连续提交位点 · DLQ        │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                            存储层                                   │
│  internal/storage：WAL · Segment · 稀疏索引 · Recovery              │
│  meta/topics.json（元数据） · consumer_offsets/offsets.log（位点）   │
└───────────────┬─────────────────────────────────────────────────────┘
                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                            基础设施层                               │
│  internal/config（配置与校验） · internal/model（领域类型）          │
│  internal/observability（slog / Prometheus） · Context / Goroutine  │
└─────────────────────────────────────────────────────────────────────┘
```

### 设计主线

GoMQ 的架构可以归纳为四条原则：

1. **先写日志，再确认。** PUBLISH 和 ACK 都只有在对应磁盘数据完成刷盘后才返回成功；磁盘写失败绝不向客户端返回成功。
2. **连续确认，才算提交。** 单条消息可以乱序 ACK，但消费组的 `CommittedOffset` 只在 `[0, N)` 全部连续确认后才向前推进并落盘。
3. **WAL 是唯一事实来源。** `topics.json`、稀疏索引、高水位、`NextOffset`、消费位点都可以从磁盘重建；内存里的 In-flight、乱序 Acked、重试状态属于会话期状态，崩溃后可以丢失并依赖重投恢复。
4. **只修复未确认的尾部，不猜测中间损坏。** 崩溃时写到一半、从未对外确认的尾部记录可以安全截断；已经落盘确认过的中间损坏必须失败退出，把定位信息交给运维。

### 目录结构

```text
gomq/
├── cmd/
│   ├── broker/            # Broker 进程入口
│   ├── gomqctl/           # 运维/演示 CLI
│   └── benchmark/         # 可复现压测入口
├── internal/
│   ├── broker/            # 生命周期、Topic/Partition、消费组、重试与 DLQ
│   ├── config/            # 默认值 + YAML + GOMQ_* 环境变量 + 启动参数
│   ├── model/             # Message / Topic / Partition 等领域类型与校验
│   ├── network/           # TCP Server、帧编解码、连接与请求分发
│   ├── httpapi/           # HTTP 管理 API
│   ├── storage/           # WAL、Segment、索引、恢复、offsets.log
│   └── observability/     # slog 日志与 Prometheus 指标
├── pkg/
│   ├── client/            # 同步 Go SDK
│   └── protocol/          # 客户端/服务端共享的帧与命令编解码
├── api/openapi.yaml       # HTTP 管理 API 描述
├── configs/               # 示例配置
├── docs/                  # 架构、协议、存储、生命周期、测试与基准文档
├── tests/                 # 集成、恢复、并发与故障测试
└── scripts/               # 基准与辅助脚本
```

### 写入路径：一条消息如何持久化

```text
Producer
   │  PUBLISH 帧（单条或批量）
   ▼
network.Connection ── 校验帧头/长度/CRC → handlePublish
   ▼
Broker.PublishBatch
   ├── 校验 Topic、消息大小、Header 与保留前缀
   ├── 按显式 Partition 或 Key 哈希/轮询选择分区
   └── 同一帧内同分区的连续消息聚合为一次批量写入
   ▼
PartitionLog.AppendBatch（每分区单 Writer 串行）
   ├── 分配连续 Offset（从高水位递增）
   ├── 编码 Log Record v1（固定头 + 变长字段 + 尾部 CRC32C）
   ├── 追加到活跃 Segment；超过 segment_size 时先滚动新段
   ├── 按 sync_policy 执行 fsync：sync 或组提交 batch
   └── 成功后推进高水位、刷新存储字节指标
   ▼
返回每条记录的 (Partition, Offset, Timestamp, Error)
```

关键点：

- **同一 Partition 串行、跨 Partition 并行**，因此单分区 Offset 天然连续，不存在多写者竞争写偏移的问题。
- `batch` 策略通过每分区 Writer 聚合请求，在 `storage.flush_interval` 或批次大小时统一刷盘一次；`sync` 策略每批立即刷盘。
- 一条记录只有在满足刷盘策略之后才对外可见；写或 `fsync` 失败时分区进入**粘性失败**状态，该批及后续写入都返回错误，重启恢复前不再接受写入。

### 消费与确认路径

```text
Consumer
   │ FETCH(Group, Topic, Partition, MaxCount)
   ▼
Broker.Fetch
   ├── 校验/声明分区所有权（无主则当前会话成为 Owner）
   ├── 处理重试队列：存在 RetryPending 时暂停该分区新消息
   ├── 从 CommittedOffset 起扫描 WAL，跳过乱序 Acked 与未过期 In-flight
   ├── 受 max_inflight / max_poll_records / 字节软上限约束
   ├── 为重投或新取出的消息登记可见性截止时间（now + visibility_timeout）
   └── 返回消息；没有可投递消息时按长轮询等待
   ▼
Consumer 处理完成
   ├── ACK(offsets...)：标记 Acked → 若连续水位前进则追加 offsets.log 并 fsync
   └── NACK(offset, error)：进入 RetryPending 退避；超限后写 DLQ 并提交原 Offset
```

- **FETCH 不推进 `CommittedOffset`**，它只把消息交给消费者并登记 In-flight。
- **ACK 可以乱序**：已确认但前面仍有空洞的 Offset 暂存在内存 `Acked` 集合中，不单独落盘。
- **连续水位推进时才写 `offsets.log`**：一次 `fsync` 把新的 `CommittedOffset` 持久化后，内存位点才更新并对外返回。
- **可见性超时**到期或连接断开的 In-flight 消息会重新变为可投递；不会增加 `Attempt` 计数，属于正常的 At-least-once 重投。
- 重试采用**分区内顺序阻塞**：存在待重试消息时，该分区暂停新消息拉取，退避到期后只重投最小 Offset；其他分区不受影响。

### 崩溃恢复流程

```text
加载 meta/topics.json（校验版本、重名、名称与分区数）
   │
   ▼
校验/补齐各 Partition 目录，检查 Segment 编号连续
   │
   ▼
顺序扫描每个 Segment 的日志记录
   ├── 校验 Magic / Version / Length 边界 / Offset 连续 / CRC32C
   ├── 最后 Segment 的合法不完整尾部 → Truncate + fsync
   └── 完整记录 CRC 错 / 中间损坏 / 非末段不完整 / 缺号 → 失败退出
   │
   ▼
推导 NextOffset / 高水位，校验或从 .log 原子重建稀疏索引
   │
   ▼
扫描 consumer_offsets/offsets.log
   ├── 仅截断合法不完整尾部
   ├── 校验位点不回退、Topic/Partition 存在、CommittedOffset ≤ 高水位
   └── 必要时原子压缩为最新位点快照
   │
   ▼
进入 Running，开始接受 TCP 与 HTTP 请求
```

### 磁盘布局

```text
<data_dir>/                                  # 默认 ./data
├── meta/topics.json                         # Topic/Partition 元数据（原子替换写入）
├── consumer_offsets/offsets.log             # 每个 (Group, Topic, Partition) 的提交位点
├── <topic>/
│   ├── partition-0/
│   │   ├── 000001.log                       # Segment 数据文件（Log Record v1 追加写）
│   │   ├── 000001.idx                       # 稀疏索引（GMQI：Offset → Position）
│   │   ├── 000002.log
│   │   └── 000002.idx
│   └── partition-1/ ...
└── __dlq.<topic>/                           # 死信 Topic，布局与普通 Topic 相同
```

- 消息日志只追加、不原地修改；Segment 默认上限 64 MiB，编号连续且永不复用。
- 稀疏索引默认每 4096 字节新增一项，是可重建的派生数据，损坏时扫描 `.log` 重建。
- 元数据采用“临时文件 → fsync → rename → 目录 fsync”的原子替换流程。
- `offsets.log` 在文件达到 4 MiB 且冗余记录达到 1024 条时，自动压缩为“每个 Key 仅保留最新位点”的快照。
- 消息日志**不会自动删除或压缩**；磁盘写满时发布失败并返回 `STORAGE_ERROR`，绝不静默丢消息。

## 核心概念与联系

### 概念速查

| 概念 | 含义 | 是否持久化 |
|---|---|---|
| **Topic** | 消息的逻辑分类，包含固定数量的 Partition | 是（`topics.json`） |
| **Partition** | Topic 下的有序追加日志，携带从 0 开始连续递增的 Offset | 分区列表持久化，日志数据在 WAL |
| **Message** | 消息实体，由 MessageID、Key、Value、Headers、Timestamp 等组成 | 是（WAL 记录） |
| **Offset** | 消息在某个 Partition 日志中的永久序号；写入后不变 | 是（随记录存储） |
| **HighWatermark** | 分区下一条待分配的 Offset（已有最大 Offset + 1） | 否，可从 WAL 重建 |
| **Producer** | 发布消息的客户端角色 | — |
| **Consumer** | 拉取消息并确认的客户端角色 | — |
| **Consumer Group** | 消费逻辑分组；不同 Group 对同一 Topic 各自维护独立进度 | 位点持久化，运行时状态按需重建 |
| **Owner** | 某 `(Group, Topic, Partition)` 当前唯一的消费会话持有者 | 否，仅内存租约 |
| **In-flight** | 已通过 FETCH 返回、尚未 ACK/NACK 的消息，带可见性截止时间 | 否，仅内存 |
| **Acked** | 已收到单条 ACK、但可能仍有前置空洞的乱序确认集合 | 否，仅内存 |
| **CommittedOffset** | 连续提交水位：`[0, CommittedOffset)` 全部已确认并持久化 | 是（`offsets.log`） |
| **RetryPending / Attempt** | 已 NACK、等待退避重投的消息及其重试次数 | 否，仅内存 |
| **DLQ** | 死信 Topic（`__dlq.<topic>`），保存超过重试上限的原消息 | 是（DLQ WAL） |
| **WAL / Segment / Index** | 追加写日志、分片文件与稀疏索引 | WAL 为事实来源，索引可重建 |
| **offsets.log** | 消费组提交位点日志，会原子压缩为最新位点快照 | 是 |

### 实体关系

```text
Topic（1）
  │ 1 : N
  ▼
Partition（按 0..N-1 编号，单分区内 Offset 严格递增）
  │ 追加写入
  ▼
Message（每个 Offset 对应唯一一条记录）
  ├── Key 用于路由；Value 为消息体；Headers 携带用户与 DLQ 元数据
  └── 物理位置由 .idx 加速定位（稀疏索引可重建）

Consumer Group（G）
  └── 对每个 (G, Topic, Partition) 维护一份独立的消费状态
        ├── CommittedOffset  ── 持久化到 offsets.log（连续水位）
        ├── Owner            ── 会话内存（同一分区同一时刻最多一个）
        ├── In-flight        ── 会话内存（有界窗口 + 可见性租约）
        ├── Acked            ── 会话内存（乱序确认，等待空洞补齐）
        ├── RetryPending     ── 会话内存（有序重试，阻塞新拉取）
        └── Attempt          ── 会话内存（仅 NACK 递增）

消息日志（WAL）不会因 ACK 被删除：
  消费只改变某个 Group 的 CommittedOffset；
  其他 Group 仍可按自己的进度重读同一份日志。
```

### 一条消息的消费状态流转

```text
                 PUBLISH 持久化成功
                        │
                        ▼
                    ┌────────┐
                    │ Stored │◀────────────────────────────────┐
                    └───┬────┘                                  │
                 FETCH  │（Owner 且在窗口内）                    │
                        ▼                                       │
                 ┌───────────┐  可见性超时 / 断连 / 重连          │
                 │ In-flight │──────────────────────────────────┤
                 └─┬───────┬─┘  （不增加 Attempt，重新可投递）    │
             ACK   │       │ NACK                              │
                   ▼       ▼                                   │
               ┌────────┐ ┌──────────────┐   退避到期重投         │
               │ Acked  │ │ RetryPending │──────────────────────┘
               └───┬────┘ └──────┬───────┘
                   │             │ Attempt > max_retries
                   │ 连续水位前进 ▼
                   │      ┌──────────────┐
                   │      │ 写入 DLQ 并   │
                   │      │ 持久化（原消息 │
                   │      │ 视为已确认）   │
                   │      └──────┬───────┘
                   ▼             ▼
            ┌────────────────────────────┐
            │ Committed（offsets.log fsync）│
            └────────────────────────────┘
```

### ACK 与连续水位

假设某个 `(Group, Topic, Partition)` 当前已提交位点为 0，分区中有 Offset 0–5 六条消息：

```text
已 ACK：     0 ✓    1 ✓    2 ✗    3 ✓    4 ✓    5 ✗
Committed： 2  （下一条待连续确认的是 Offset 2）
```

- Offset 1 确认后，水位从 0 推进到 2，并写入 `offsets.log`。
- Offset 3、4 虽然已 ACK，但前面的 2 还没确认，因此只放在内存 `Acked` 集合中，不改变 `CommittedOffset`。
- 只有 Offset 2 被 ACK 后，水位一次性从 2 跳到 5，并写入、`fsync` 一条 `CommittedOffset = 5` 的记录。
- 如果此时崩溃，恢复后 `CommittedOffset = 2`，Offset 2–5 都会被重新投递——可能重复，但不会丢失。

**为什么不能按最大 ACK 推进？** 因为那样会在 2 未确认时把水位写到 5，崩溃后 Offset 2 永远被跳过。GoMQ 选择“宁可重投未连续确认的消息，也不跳过空洞”，这是其 At-least-once 语义的核心。

### 消费组、所有权与 Fencing

- v1.0 不做动态 Rebalance，采用**静态分配给单 Owner**：首个对某分区发起 FETCH 的会话成为 Owner；同组其他活跃会话会收到 `PARTITION_OWNED_BY_OTHER`。
- Owner 通过 FETCH / ACK / NACK / HEARTBEAT 保持活跃；断连或空闲超过 `consumer.session_timeout` 后释放所有权。
- 同一个 `ClientID` 重连会触发 **Fencing**：Broker 关闭旧连接并把所有权交给新会话，同时清理旧会话的 In-flight 与未提交的乱序 Acked 状态，未 ACK 消息之后重投。
- 所有权与 In-flight 都是**会话级内存状态**，Broker 重启后不保留；持久化的只有 `CommittedOffset`。消费者重连后重新 FETCH 即可从已提交位点继续。

### 重试与死信队列

- 默认 `retry.max_retries = 3`：首次投递 `Attempt = 0`。第 1、2、3 次 NACK 分别等待 1s、2s、4s（`min(initial_backoff × 2^(n-1), max_backoff)`）；第 4 次失败时 `Attempt > 3`，转入 DLQ。
- 重试计数与 `RetryPending` 只保存在内存中；断连、Fencing 或 Broker 重启后清空，按首次投递重新计数。
- 超限后先将消息写入 `__dlq.<topic>` 并按其刷盘策略持久化，成功后再提交原 Offset；DLQ 记录复制原消息的 Key/Value/MessageID，并追加 9 个 `gomq-dlq-*` 元数据 Header（原 Topic/Partition/Offset、Group、错误信息、累计失败次数等）。
- DLQ 写入与原 Offset 提交无法跨 Topic 原子完成：若 DLQ 写入成功但提交原 Offset 前崩溃，重启后会再次投递并可能产生重复 DLQ 记录。**设计取舍是允许 DLQ 重复，以保证原消息不丢失**；下游可结合 `gomq-dlq-original-topic/partition/offset/message-id` 做幂等去重。
- 用户 Header 最多 48 个且不允许 `gomq-` 前缀，为 DLQ 保留元数据空间；当 DLQ 消息超过 `broker.max_message_size` 或 Header 名额不足时，按优先级省略可选元数据，尽量保留原始消息完成死信。

## 关键取舍

GoMQ 的每项设计都是“明确选择一种代价”，而不是试图同时得到所有好处：

| 设计决策 | 选择 | 放弃 / 代价 | 理由 |
|---|---|---|---|
| **部署形态** | 单节点 Broker，完善单机可靠性 | 无集群、复制、主从切换与高可用 | 聚焦消息从写入到确认的完整正确性，范围可控、可验证 |
| **持久化** | 每分区追加写 WAL + Segment | 写入受磁盘与 `fsync` 限制；磁盘空间持续增长 | 内存队列无法跨进程崩溃恢复；WAL 是可重放、可校验、可重建的事实来源 |
| **刷盘策略** | 只提供 `sync` 与组提交 `batch`，拒绝 `async` | 吞吐上限受磁盘刷盘能力约束 | 避免“返回成功但未真正持久化”的模糊语义，保证确认即持久 |
| **写入并发** | 每分区单 Writer 串行，跨分区并行 | 单分区写入无法多线程并行 | Offset 严格连续、单分区顺序简单可证；不同分区可水平扩展 |
| **稀疏索引** | 索引是派生数据，缺失/损坏时扫描日志重建 | 重建耗时随日志体积增长 | 降低索引损坏导致的不可用；启动时以 WAL 为准 |
| **读路径缓存** | 每分区最多缓存 8 个只读 Segment 句柄（LRU） | 首次打开文件有系统调用开销 | 平衡文件描述符占用与顺序读性能 |
| **ACK 提交** | 只提交连续水位，乱序 ACK 暂存内存 | 崩溃后可能重投未连续确认的消息 | 保证不跳过空洞，以 At-least-once 换取简单、确定的正确性 |
| **消费组协调** | 静态分配 + 单 Owner 租约 + 同 ClientID Fencing | 不支持自动扩缩容与动态 Rebalance | 避免引入完整组协调协议；所有权可随连接重建，位点独立持久化 |
| **投递语义** | At-least-once，要求消费者幂等 | 不提供 Exactly-once 与事务消息 | 发布成功即持久化、未确认可重投；超时、断连、崩溃窗口内均可能重复 |
| **重试策略** | 分区内顺序阻塞重试，退避后只重投最小 Offset | 毒消息会阻塞该分区新消息（队头阻塞） | 保持分区内顺序，避免跳过失败消息破坏业务顺序；其他分区不受影响 |
| **DLQ 一致性** | 先写 DLQ 成功，再提交原 Offset | 两步之间崩溃可能产生重复 DLQ 记录 | 跨 Topic 无原子事务，选择“可重复但不丢失” |
| **通信分层** | TCP 二进制数据面 + HTTP REST 控制面 | 需维护两套协议与服务 | 高频消息路径紧凑高效；管理与观测沿用标准库 `net/http`，不引入 Web 框架 |
| **位点日志** | `offsets.log` 组提交并按快照自动压缩 | 压缩瞬间有额外磁盘 IO 与临时空间 | 避免位点日志随 ACK 次数无限增长，重启只读最新快照 |
| **内存状态** | In-flight、Acked、RetryPending 仅内存，空闲消费状态 10 分钟回收 | 崩溃/断连后需要重投；冷消费组再次访问需从 `offsets.log` 加载 | 减少持久化写入次数；状态可安全重建，唯一必须持久化的是提交位点 |
| **观测治理** | 指标标签值有界（`_invalid` / `_unknown` / `_other`，前 256 组精确） | 超出上限的 group 维度不再逐个区分 | 防止高基数码表拖垮 Prometheus；保留前 256 个常见 group 的精确观测 |
| **依赖与部署** | 仅两个直接外部依赖，标准库优先，默认只绑回环地址 | 配置加载、CLI、路由等需自己接入；v1.0 无认证鉴权/TLS | 依赖面小、构建与审计成本低；默认回环绑定避免无鉴权服务直接暴露公网 |

## 可靠性语义与边界

- **发布成功 = 持久化成功**：PUBLISH 响应只在满足 `sync_policy` 后返回。若请求超时，消息可能已经写入；Broker 不按 MessageID 去重，需要业务幂等或后续版本的幂等 Producer。
- **消费是 At-least-once**：断连、ACK 响应丢失、可见性到期、重试状态丢失或崩溃都可能让同一条消息再次投递。
- **恢复只修尾、不猜中段**：只有最后 Segment 的合法不完整尾部会截断；完整记录 CRC 错、中间损坏、Segment 缺号或前缀字段损坏都会启动失败并报告文件与字节位置。
- **`kill -9` 不等于断电**：`kill -9` 进程时操作系统页缓存通常还在；但 GoMQ 不依赖这种运气，仍按 `fsync` 语义保证持久性。
- **DLQ 允许重复**：跨 Topic 无法原子提交，先写 DLQ 后提交原 Offset，极端崩溃窗口允许重复死信，但不会丢失原消息。
- **v1.0 能力边界**：单节点；无集群/副本/故障转移；无 Exactly-once 与事务；无动态 Rebalance；无认证鉴权/TLS；无 Web 控制台；消息日志不自动清理/压缩（仅 `offsets.log` 自动压缩）。

完整语义与崩溃窗口见 [docs/message-lifecycle.md](docs/message-lifecycle.md)。

## 快速开始

### 环境要求

- Go 1.26 或更新版本（见 `go.mod`）
- Docker 与 Docker Compose（可选，用于容器部署）

### 本地运行

```bash
go run ./cmd/broker -config configs/gomq.yaml
```

Broker 默认监听：

- TCP 数据面：`127.0.0.1:9092`
- HTTP 管理 API：`127.0.0.1:8080`
- Prometheus 指标：`127.0.0.1:9090/metrics`（`metrics.enabled: true` 时）

创建 Topic 并查看状态：

```bash
curl -s -X POST http://127.0.0.1:8080/api/v1/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"order.created","partitions":3}'

curl -s http://127.0.0.1:8080/api/v1/health
curl -s http://127.0.0.1:8080/api/v1/metrics
```

用 CLI 发布与拉取：

```bash
go run ./cmd/gomqctl publish -topic order.created -partition 0 -key order-1 -value "hello"
go run ./cmd/gomqctl fetch   -topic order.created -group order-service -partition 0 -max 10
```

> `gomqctl fetch` 只拉取、不发送 ACK，因此不会推进消费组的 `CommittedOffset`；再次 fetch 仍可读到同一批消息。真实消费程序应使用 Go SDK，并在业务处理成功后显式调用 `Ack`。

### Docker Compose

```bash
docker compose up --build -d
docker compose ps
```

容器以非 root 用户运行，`/data` 使用命名卷持久化。由于 v1.0 没有认证鉴权，宿主端口默认只绑定到 `127.0.0.1`。如端口被占用，可覆盖宿主映射而不改变容器端口：

```bash
GOMQ_TCP_PORT=19092 GOMQ_HTTP_PORT=18080 GOMQ_METRICS_PORT=19090 docker compose up -d
```

等待 healthcheck 通过后，按映射后的端口访问即可。停止：

```bash
docker compose down
```

## 配置

配置优先级：**内置默认值 < YAML 文件 < `GOMQ_*` 环境变量 < 启动参数**。YAML 拒绝未知字段（旧版 `producer.batch_timeout` 键会被接受并忽略）；所有配置在启动前校验，错误字段路径会一次性返回。完整示例见 [configs/gomq.yaml](configs/gomq.yaml)。

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `broker.host` | `127.0.0.1` | TCP、HTTP API 与指标的绑定地址 |
| `broker.port` | `9092` | TCP 数据面端口 |
| `broker.http_port` | `8080` | HTTP 管理 API 端口 |
| `broker.data_dir` | `./data` | WAL、元数据与消费位点目录 |
| `broker.max_message_size` | `1048576` | 单条消息编码负载（Headers + MessageID + Key + Value）最大字节数，默认 1 MiB |
| `storage.segment_size` | `67108864` | 单个 Segment 滚动阈值，默认 64 MiB |
| `storage.index_interval` | `4096` | 稀疏索引追加间隔（字节） |
| `storage.sync_policy` | `batch` | `sync`（每批立即 `fsync`）或 `batch`（组提交） |
| `storage.flush_interval` | `2ms` | `batch` 组提交最长等待时间 |
| `producer.batch_size` | `100` | 单次组提交聚合的最大消息条数 |
| `consumer.max_poll_records` | `100` | 单次 FETCH 返回的最大消息条数 |
| `consumer.visibility_timeout` | `30s` | In-flight 消息的可见性租约 |
| `consumer.session_timeout` | `30s` | Owner 会话空闲租约 |
| `consumer.max_inflight` | `100` | 每个分区同时处于 In-flight 的消息上限 |
| `retry.max_retries` | `3` | 首次投递后允许的 NACK 重试次数，超限进入 DLQ |
| `retry.initial_backoff` | `1s` | 首次重试退避时间 |
| `retry.max_backoff` | `30s` | 退避时间上限 |
| `metrics.enabled` / `metrics.port` | `true` / `9090` | 是否暴露 Prometheus `/metrics` 及端口 |
| `log.level` / `log.format` | `info` / `text` | `slog` 日志级别与格式（`text`/`json`） |

启动参数：`-config`、`-host`、`-port`、`-http-port`、`-data-dir`、`-sync-policy`、`-log-level`。

## HTTP 管理 API

所有响应均为 `application/json`；未知 JSON 字段返回 400，错误统一为：

```json
{"error":{"code":"TOPIC_ALREADY_EXISTS","message":"topic \"order.created\" already exists"}}
```

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/health` | Broker 健康检查 |
| `GET` | `/api/v1/brokers` | Broker ID、版本、状态与 Topic 数量 |
| `POST` | `/api/v1/topics` | 创建 Topic（`{"name":"...","partitions":3}`） |
| `GET` | `/api/v1/topics` | 列出 Topic |
| `GET` | `/api/v1/topics/{name}` | 查询 Topic 详情 |
| `GET` | `/api/v1/consumers` | 消费组及其提交位点 |
| `GET` | `/api/v1/metrics` | JSON 指标快照 |

管理 API 与 Prometheus 指标均无认证鉴权，默认仅绑定回环地址；请勿将控制面直接暴露到不可信网络。完整定义见 [api/openapi.yaml](api/openapi.yaml)。

## TCP 协议与 Go SDK

数据面使用长度前缀 + CRC32C 的自定义二进制帧，协议细节见 [docs/protocol.md](docs/protocol.md)。命令包括：

- `CONNECT`、`PING`、`HEARTBEAT`
- `PUBLISH`（单条或批量记录）
- `FETCH`（长轮询拉取，带所有权声明与 In-flight 跟踪）
- `ACK`（单条或批量确认，推进连续水位）
- `NACK`（上报失败，触发重试或 DLQ）
- `ERROR`

Go SDK 最小示例：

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

## 可观测性

`metrics.port` 上的 `GET /metrics` 暴露 Prometheus 指标（`metrics.enabled: true` 时）。核心指标包括：

- `gomq_messages_published_total{topic,partition}`、`gomq_publish_failures_total{topic,partition}`
- `gomq_messages_consumed_total{group,topic,partition}`、`gomq_consume_failures_total{group,topic,partition}`
- `gomq_retries_total{group,topic,partition}`、`gomq_dlq_messages_total{group,topic,partition}`
- `gomq_publish_duration_seconds`、`gomq_fetch_duration_seconds`、`gomq_ack_duration_seconds`
- `gomq_active_connections`、`gomq_active_sessions`
- `gomq_storage_bytes{topic,partition}`、`gomq_consumer_lag{group,topic,partition}`

同时注册 Go Runtime 与进程指标；`GET /api/v1/metrics` 提供轻量 JSON 快照。为防止标签基数失控：非法名称与越界分区映射为 `_invalid`，合法但不存在的 Topic 映射为 `_unknown`，前 256 个不同合法消费组名精确导出，更多消费组归入 `_other`。空闲且无引用的消费组内存状态（默认 10 分钟）会被 janitor 清理，已提交位点仍保存在 `offsets.log` 并在下次访问时重新加载。

日志使用标准库 `log/slog`，支持 `text`/`json` 格式与 `debug`/`info`/`warn`/`error` 级别。

## 基准测试

基准遵循 [docs/design-decisions.md](docs/design-decisions.md) 中 D15 的标准化矩阵：消息大小（100 B / 1 KiB / 10 KiB）× Producer 并发（1 / 10 / 50 / 100）× 持久化策略（`memory` 内存对照 / `sync` / `batch`）× 批量大小（10 / 50 / 100），共 108 个单元；每单元预热后测量固定时长，至少 3 轮取中位数。

```bash
go run ./cmd/benchmark \
  -duration 500ms -warmup 100ms -rounds 3 \
  -out docs/benchmark-results.json \
  -markdown docs/benchmark.md
```

或使用脚本：

```bash
make benchmark
./scripts/benchmark.sh        # bash
./scripts/benchmark.ps1       # PowerShell
```

报告包含 Producer 吞吐、发布 RPC 延迟 P50/P95/P99、端到端延迟 P50/P95/P99、CPU、内存、磁盘写入吞吐/IOPS 与 Goroutine 数。环境、完整结果与性能回退分析见 [docs/benchmark.md](docs/benchmark.md)。

## 测试与验证

```bash
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

测试覆盖协议帧编解码与非法帧、WAL/索引/CRC 与滚动、合法尾部截断与中间损坏恢复、真实子进程强制终止恢复（20 轮）、消费组隔离/乱序 ACK/可见性重投/Fencing、重试与 DLQ 崩溃窗口、并发发布消费、关闭排空、HTTP API、指标与 Goroutine 泄漏检查。测试证据见 [docs/testing.md](docs/testing.md)。

## 文档导航

- [docs/architecture.md](docs/architecture.md) — 分层组件、数据流、并发模型与生命周期
- [docs/storage.md](docs/storage.md) — 磁盘布局、Log Record v1、Segment、稀疏索引与恢复
- [docs/message-lifecycle.md](docs/message-lifecycle.md) — 消息状态、In-flight、ACK/位点、重试/DLQ 崩溃窗口
- [docs/protocol.md](docs/protocol.md) — TCP 帧格式、命令、状态码与 HTTP API
- [docs/design-decisions.md](docs/design-decisions.md) — 架构决策与取舍记录
- [docs/testing.md](docs/testing.md) — 并发、故障注入与验收证据
- [docs/benchmark.md](docs/benchmark.md) — 基准环境、矩阵与结果分析
- [api/openapi.yaml](api/openapi.yaml) — HTTP 管理 API 的 OpenAPI 描述
- [CHANGELOG.md](CHANGELOG.md) — 版本变更记录

## 适用范围与后续方向

GoMQ v1.0 适合用作学习消息中间件原理与可靠存储设计的完整样本、单机轻量消息缓冲，以及可复现实验平台。它不适用于要求高可用、多副本容灾或强事务一致性的生产场景。

后续版本计划评估：消息日志保留与归档、动态消费组 Rebalance、鉴权与 TLS、消息压缩、幂等 Producer，以及多节点复制与故障转移。详见 [docs/design-decisions.md](docs/design-decisions.md)。

## 许可证

MIT — 见 [LICENSE](LICENSE)。
