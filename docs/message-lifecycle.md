# GoMQ 消息生命周期与可靠性语义

> 状态：v1.0 基线（S1 冻结；S5 Consumer Group / In-flight / ACK / offsets.log 与 S6 Retry / DLQ 语义已实现）
> 关联：[architecture.md](architecture.md) · [protocol.md](protocol.md) · [storage.md](storage.md)

本文档回答六个核心问题：消息投递状态如何流转、In-flight 如何管理、ACK 与 Offset 如何持久化、Retry/DLQ 的崩溃窗口如何界定、Topic/Partition 如何恢复、Producer 重试与重复消息的边界在哪里。

## 1. 两条主线与术语

一条消息在 GoMQ 中有两条独立的生命周期主线：

1. **发布侧（Producer → Broker）**：消息只有两种状态——未持久化 / 已持久化（Stored）。
2. **消费侧（Broker → Consumer Group）**：针对每个 `(Group, Topic, Partition)` 独立维护投递状态。

核心术语：

| 术语 | 含义 | 是否持久化 |
|---|---|---|
| Stored | 消息已完整写入 Partition 日志，Offset 已分配 | 是（WAL 记录） |
| HighWatermark | 分区下一条待分配的 Offset（已有最大 Offset + 1） | 否（可从 WAL 重建） |
| Fetched / In-flight | 已通过 FETCH 返回给 Owner Consumer，等待 ACK/NACK | 否（仅会话内存） |
| Acked | Consumer 已确认该消息 | 否（仅内存，乱序 ACK 集合） |
| CommittedOffset | 连续水位：`[0, CommittedOffset)` 内的消息全部已确认并已持久化 | 是（`offsets.log`） |
| RetryPending | 消费失败，等待退避后重投 | 否（仅内存，崩溃后重投相当于 Attempt 重置） |
| DeadLettered | 超过重试上限，已写入 DLQ Topic | 是（DLQ 日志记录） |

**关键区分**：

- `Acked` 是消费者对单条消息的确认，可能乱序；`CommittedOffset` 是连续水位，只有空洞被填平才会前进并落盘。
- `Acked`（内存）≠ `CommittedOffset`（已持久化）。崩溃时前者丢失、可能导致重复投递；后者不回退。

## 2. 消息投递状态机（每个 Group × Topic × Partition 独立）

```
                    PUBLISH 持久化成功
                           │
                           ▼
                    ┌─────────────┐
                    │   Stored    │◀──────────────────────────────┐
                    └──────┬──────┘                               │
                           │ FETCH（Owner，且在窗口内）              │
                           ▼                                      │
                    ┌─────────────┐   租约超时 / Owner 断开 / 重连   │
                    │  In-flight  │──────────────────────────────┤
                    └──┬───────┬──┘  （不增加 Attempt，重新可投递）  │
                 ACK   │       │  NACK                               │
                       ▼       ▼                                     │
                ┌──────────┐  ┌──────────────┐  退避到期重投          │
                │  Acked   │  │ RetryPending │─────── In-flight ────┘
                └────┬─────┘  └───────┬──────┘
                     │                │ Attempt > max_retries
                     │ 连续水位前进     ▼
                     │        ┌─────────────────┐
                     │        │ DLQ 写入并持久化  │
                     │        │（原消息视为 Acked）│
                     │        └────────┬────────┘
                     ▼                 ▼
             ┌────────────────────────────────┐
             │ Committed（offsets.log fsync）  │
             └────────────────────────────────┘
```

说明：

- 消息的 `Stored` 副本始终保留在消息日志中，直到未来版本引入数据保留清理；消费状态（Acked/Committed/重试计数）是**每个 Group 独立的元数据**，不会修改原消息日志。
- 不同 Group 对同一 Partition 各自维护独立的 In-flight、Acked、CommittedOffset、RetryPending、Attempt 计数。
- `Attempt` 仅由 NACK 增加；租约超时、Owner 断开、Broker 崩溃后的重新投递不增加 Attempt（属于“可能重复投递”的正常范畴）。

## 3. Consumer Group 成员关系与 Partition 所有权（静态分配）

v1.0 不做动态 Rebalance，采用**静态声明式分配 + 单 Owner 租约**：

1. 每个 TCP 连接通过 `CONNECT.ClientID` 标识消费者成员身份；角色为 Consumer 或 Both。
2. Consumer 通过 `FETCH(Group, Topic, Partition)` **显式声明**自己要消费的分区（类似 Kafka `assign`，由客户端静态指定，Broker 不自动重平衡）。
3. 每个 `(Group, Topic, Partition)` 同一时刻最多一个 Owner：
   - 分区无 Owner 时，首个 FETCH 的连接成为 Owner；
   - 已有其他活跃 Owner 时，返回 `PARTITION_OWNED_BY_OTHER`；
   - Owner 必须通过 FETCH/ACK/NACK/HEARTBEAT 保持活跃；连接断开（EOF/RST/写失败）或空闲超过 `consumer.session_timeout` 时，立即释放其持有的全部分区所有权。
4. **同 ClientID 重新连接（Fencing）**：新连接 CONNECT 时若发现同一 ClientID 的旧连接仍活跃，Broker 主动关闭旧连接（旧连接上的在途请求失败），新连接接管该 ClientID 的分区所有权；旧会话的 In-flight 记录全部清除，未 ACK 消息在后续 FETCH 中重投。这保证消费者进程重启/网络重连后能收回自己的分区，而不会立刻收到 `PARTITION_OWNED_BY_OTHER`。
5. **Broker 重启后**：所有权关系不持久化，全部为空；持久化的只有 `CommittedOffset`。Consumer 重连后重新 FETCH 即可重新声明所有权，从 CommittedOffset 之后继续消费。
6. **Consumer 掉线/崩溃后**：其持有的分区变为无主；下一位 Owner 拉取时，从 `CommittedOffset` 之后开始，已被 ACK 但未提交的乱序消息会重新投递（At-least-once）。
7. v1.0 不支持同一 Group 内“消费者加入/退出自动重分配分区”；如需扩展消费者，需要重启该 Group 的消费者并按静态约定各自声明不同分区（或等待 v1.5 动态 Rebalance）。

## 4. In-flight 窗口与可见性租约

- **有限 In-flight 窗口**：每个 `(Group, Topic, Partition)` 同时处于 In-flight 的消息数上限为 `consumer.max_inflight`（默认 100）；单次 FETCH 返回条数不超过 `consumer.max_poll_records` 与 `MaxCount`。
- **同一 Partition 仅一个 Owner Consumer 持有**，但该 Consumer 可以同时持有窗口内多条消息并乱序处理/乱序 ACK。
- **可见性超时（Visibility Timeout）**：每条消息被 FETCH 返回时登记租约，截止时间为 `now + consumer.visibility_timeout`（默认 30s）。到期仍未 ACK/NACK 的消息从 In-flight 移除，重新变为可投递状态；后续 FETCH 会优先重投这些 Offset。
- 窗口已满时，新的 FETCH 立即返回 `OK, Count=0`（不阻塞等待 ACK）。
- FETCH 选取消息的算法（从 `CommittedOffset` 起顺序扫描）：
  1. 若该分区存在任意 `RetryPending` 记录且未到退避时间：返回空（长轮询在最近退避到期时唤醒）；到期后仅重投待重试集合中 Offset 最小的一条，期间不返回新消息；
  2. 跳过 `Acked`（乱序已确认）与仍在租约内的 In-flight Offset；
  3. 其余未确认消息按 Offset 升序返回，直到达到条数/字节/窗口上限；
  4. 跳过已 Acked 的 Offset 不改变 `CommittedOffset`，水位仍受最小未确认 Offset 约束。
- ACK 必须针对当前 In-flight 中的 Offset；已小于 `CommittedOffset` 的重复 ACK 视为幂等成功；其他未知 Offset 返回 `INVALID_ACK_OFFSET`。

## 5. ACK、连续位点与持久化关系

### 5.1 乱序 ACK 示例

```
Offset:        1   2   3   4   5
ACK 状态:      ✓   ✓   ✗   ✓   ✓
连续提交位点: 2   （即 CommittedOffset = 3，下一条待确认为 Offset 3）
```

- Offset 4、5 已 ACK，但只存在于内存 `Acked` 集合中，**不会越过 3 提交**。
- 只有 Offset 3 被 ACK（或经 NACK 超限转 DLQ 视为确认）后，连续水位一次性推进到 6，并追加一条 `CommittedOffset = 6` 的 `offsets.log` 记录、`fsync` 后才返回新提交位点。
- 崩溃恢复后：`CommittedOffset = 3`；Offset 3、4、5 都会被重新投递（重复，但不丢失）。

### 5.2 持久化关系总结

| 数据 | 存放位置 | 写入时机 | 崩溃后结果 |
|---|---|---|---|
| 消息内容 | `<topic>/partition-N/*.log` | PUBLISH，按 sync_policy 刷盘 | 已确认发布的消息不丢 |
| 乱序 Acked 集合 | 内存 | ACK 时标记 | 丢失 → 未提交消息重投 |
| In-flight 租约 | 内存 | FETCH 时登记 | 丢失 → 全部重投 |
| RetryPending / Attempt | 内存 | NACK 时记录 | 丢失 → 按首次投递重投 |
| CommittedOffset | `consumer_offsets/offsets.log` | 连续水位前进时追加并 `fsync` | 不回退；重启从该位点继续 |
| Topic/Partition 列表 | `meta/topics.json` | 创建 Topic 时原子写入 | 保留 |

> S5 实现说明：Owner 会话租约、In-flight 可见性截止时间与乱序 Acked 集合均只驻留内存；租约/可见性到期在下一次访问该分区状态（或 FETCH 长轮询按最近到期时间唤醒）时清理并唤醒等待者。HEARTBEAT 与连续有效的 FETCH 只续期 Owner 会话租约，不延长单条消息固定的可见性截止时间；会话断开、空闲超时或同 ClientID Fencing 会清除未提交的乱序 Acked 与 In-flight（已提交位点保留），未 ACK 消息按 At-least-once 重投。

> S6 实现说明：RetryPending 与 Attempt 以 Offset 为键保存在对应 `(Group, Topic, Partition)` 的内存状态中（并发乱序 NACK 时可同时存在多条，FETCH 优先处理 Offset 最小的一条并暂停该分区新消息）；退避到期没有独立后台计时器，由 FETCH 长轮询按最近退避/可见性截止时间唤醒并在访问时惰性重投。NACK、消息可见性到期、会话释放/空闲超时/Fencing 或 Broker 重启都不会自动增加 Attempt：释放/Fencing/重启清除重试状态后按首次投递（`Attempt = 0`）重投，可见性到期重投保持当前 Attempt。DLQ Topic `__dlq.<topic>` 在第一次需要转入 DLQ 时自动创建并写入 `meta/topics.json`（Partition 数与原 Topic 一致）；DLQ 写入沿用该分区 WAL 的刷盘策略，不额外引入后台 Worker，写入成功后才提交原 Offset 到 `offsets.log`；任一环节失败都保持内存状态不变，原消息仍可重投。

## 6. Retry 与 DLQ 的语义和崩溃窗口

### 6.1 策略

- `retry.max_retries`（默认 3）指**首次投递之后允许的重试次数**；初始投递 `Attempt = 0`。
- 第 n 次 NACK（`Attempt = n`）：
  - `n <= max_retries`：进入 `RetryPending`，退避 `min(initial_backoff × 2^(n-1), max_backoff)`；退避期间**暂停该分区新消息的 FETCH**，到期后仅重投该 Offset，`Attempt = n`。
  - `n > max_retries`：写入 DLQ 并持久化，随后将原 Offset 视为已确认，推进连续水位。
- 顺序语义：由于重试期间暂停新消息投递，同一 Partition 内正常消息不会被“跳过失败消息”继续消费；`CommittedOffset` 也始终停在失败 Offset 之前，直到其 ACK 或转入 DLQ。代价是失败消息会阻塞该分区（Head-of-line），这是 v1.0 为简化顺序保证与可靠性而明确接受的取舍（见 `design-decisions.md` D9）。同一次 FETCH 可能已把后续多条消息返回给 Consumer 进入 In-flight；这些已投递消息不会被 Broker 撤回，但重试未解决前不会再返回新的消息，重试集合按最小 Offset 优先重投，已投递消息在可见性到期后也会在重试解除后按序重投。

### 6.2 DLQ 设计

- DLQ Topic 命名：`__dlq.<原Topic>`；当拼接后超过 128 字节 Topic 名上限时使用确定性紧凑形式 `__dlq.<原Topic 前 105 字节>.<SHA-256(原Topic) 前 16 位十六进制>`（总长 128 字节，保留长公共前缀的区分能力）。首次需要时自动创建，Partition 数与原 Topic 一致，保持原 Partition ID。
- DLQ 记录：Key、Value、MessageID 复制原消息；Timestamp 为写入 DLQ 的时间；Headers = 原消息用户 Header（不含 `gomq-` 前缀） + 以下 Broker 保留 Header：

| Header Key | Value（UTF-8） |
|---|---|
| `gomq-dlq-original-topic` | 原 Topic 名 |
| `gomq-dlq-original-partition` | 原 Partition ID（十进制） |
| `gomq-dlq-original-offset` | 原 Offset（十进制） |
| `gomq-dlq-original-timestamp` | 原消息时间戳（Unix 毫秒，十进制） |
| `gomq-dlq-original-message-id` | 原 MessageID（可为空） |
| `gomq-dlq-group` | Consumer Group 名 |
| `gomq-dlq-error` | NACK 上报的错误信息（最长 512 字节；预算不足时截断为剩余字节） |
| `gomq-dlq-attempts` | 累计失败次数（十进制） |
| `gomq-dlq-failed-at` | 转入 DLQ 的时间（Unix 毫秒，十进制） |

- 保留前缀 `gomq-`：用户发布的 Header Key 不允许以 `gomq-` 开头（返回 `INVALID_REQUEST`），用户 Header 最多 48 个，确保追加 DLQ 元数据后不超过 64 个上限。
- 消息大小预算：DLQ 记录的 `MessageID + Key + Value + Headers 编码长度` 不得超过 `broker.max_message_size`。构造时优先保留原 ID/Key/Value 及用户 Header；剩余预算按 `original-topic`、`original-partition`、`original-offset`、`group`、`attempts`、`failed-at`、`original-timestamp`、`error`（可截断）、`original-message-id` 顺序添加元数据 Header。空间或 64 个 Header 名额不足时省略可选元数据 Header，而不是让 DLQ 写入失败；原消息本身合法即可完成死信。
- 客户端 PUBLISH 禁止写入 `__` 开头的内部 Topic（返回 `INVALID_TOPIC`），但允许通过 FETCH 读取 `__dlq.*` 用于消费与审计。

### 6.3 崩溃窗口（At-least-once 边界）

```
原消息 Offset O（In-flight）
      │ NACK 次数超过上限
      ▼
[1] 写入 __dlq.<topic> 并按其刷盘策略持久化
      │
      ▼
[2] 将原 Offset O 视为 Acked → 推进连续水位 → 追加 offsets.log 并 fsync
      │
      ▼
返回 NACK 响应 DeadLettered=1
```

| 崩溃时点 | 重启后行为 | 结论 |
|---|---|---|
| [1] 之前 | 原消息未确认，重新投递并可再次重试 | 不丢 |
| [1] 之后、[2] 之前 | DLQ 已有一条；原消息重新投递，若再次失败会再写一条 DLQ | **DLQ 允许重复，不丢** |
| [2] 之后、响应之前 | 原 Offset 已提交；Consumer 重发 NACK 会因 Offset 不在 In-flight 返回 `INVALID_ACK_OFFSET`，不影响正确性 | 不丢不重（原分区） |

明确不承诺：

- DLQ 写入与原 Offset 提交之间**没有跨 Topic 原子事务**；允许 DLQ 重复消息。
- 识别重复的方式：以 `gomq-dlq-original-topic + original-partition + original-offset + original-group + attempts` 作为业务幂等键（同一轮失败重试的 attempts 相同，可据此识别崩溃窗口产生的重复）。
- DLQ 写入失败（磁盘错误）时：NACK 返回 `STORAGE_ERROR`，原消息保持未确认，租约到期后重投；绝不先推进原 Offset。

## 7. Producer 超时、重试与重复消息语义

```
Producer ──PUBLISH──▶ Broker 写入 WAL（按 sync_policy 刷盘）──▶ 返回成功
```

- **成功响应条件**：只有消息写入满足当前 `sync_policy` 的持久化条件后，PUBLISH 才返回该条成功。
- **超时不确定性**：如果 Broker 已写入成功但响应在返回途中丢失/超时，Producer 无法判断消息是否成功；此时重发会产生重复消息。
- **v1.0 不承诺**：
  - 不承诺 Producer 自动重试的幂等性；
  - Broker 不按 `MessageID` 去重，不保证 `MessageID` 唯一；
  - 客户端 SDK 默认不自动重试 PUBLISH（由调用方按业务语义决定）。
- **扩展空间**：`MessageID` 字段已在协议与记录格式中预留并贯穿存储；消费者可用 `(Topic, Partition, Offset)` 或业务 `MessageID` 做幂等；未来版本可在不破坏格式的前提下引入 Producer ID / 幂等序列号。
- **At-least-once 结论**：GoMQ v1.0 提供的是“已确认发布不丢 + 未确认消费可重投”的至少一次语义，业务消费者必须幂等；不宣称 Exactly-once。

## 8. Topic 与 Partition 元数据的一致性

- Topic 创建是配置类操作：先原子落盘 `meta/topics.json`，再创建 Partition 目录，再更新内存（见 [storage.md](storage.md) 第 2 节）。
- Broker 重启后：从 `topics.json` 恢复 Topic 与 Partition 数量，为每个 Partition 恢复 Segment 与索引；日志存在但元数据未登记的目录不加载；编号缺号/记录损坏按存储恢复规则处理。
- v1.0 不支持删除 Topic，因此不存在“已删除 Topic 的 Offset 残留”问题；`offsets.log` 中引用不存在的 Topic 视为损坏，启动失败。

## 9. 故障场景速查

| 场景 | Broker 行为 | 对消息的影响 |
|---|---|---|
| Producer 发送中断开 | 连接清理；已写入的消息仍在 WAL | 可能成功但发送方未知，重发可能重复 |
| Consumer 处理中崩溃/断连 | 释放分区所有权；清除 In-flight | 未 ACK 消息重新投递 |
| Consumer 长时间不 ACK | 可见性租约到期 | 消息重新变为可投递 |
| Broker 被 `kill -9` | 重启执行 Recovery；所有权清空；从 offsets.log 恢复 CommittedOffset | 已确认发布不丢；未提交消费重投 |
| 日志末尾写入不完整 | 重启截断不完整尾部 | 该记录从未被确认，不违反承诺 |
| 日志中间损坏/CRC 错误 | 启动失败并报告位置 | fail fast，不猜测、不静默截断 |
| ACK 响应丢失 | Consumer 重发 ACK（幂等）或消息重投 | 可能重复，不丢 |
| DLQ 写入后崩溃 | 原消息重投，可能再次进入 DLQ | DLQ 可能重复，不丢 |
| 磁盘写入/fsync 失败 | 返回 `STORAGE_ERROR`，不返回成功 | 不确认；由调用方重试或告警 |
| 重试等待期间断连/重启 | 释放所有权或重启清空内存重试状态 | 原消息按首次投递重投（Attempt=0），可能重复，不丢 |

## 10. v1.0 明确不提供的能力

- Exactly-once、事务消息、幂等 Producer、跨 Partition/跨 Topic 原子写入。
- 动态 Rebalance、自动分区再均衡、消费者组协调协议（JoinGroup/SyncGroup 等）。
- 消息 TTL、延迟队列、优先级队列、消息压缩、Header 过滤。
- 自动数据保留与删除（消息 WAL Segment 的 Retention/Compaction）；`consumer_offsets/offsets.log` 仅对自身位点 Key 空间自动压缩为最新位点快照，不属于消息数据的保留/压缩策略。