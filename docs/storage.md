# GoMQ 存储引擎设计

> 状态：v1.0 基线（S1 冻结；S3 WAL / Segment / 稀疏索引 / 刷盘已实现；S4 Recovery 与崩溃一致性已实现；S5 Consumer Offset 日志已实现；v1.0.x 整改补充读句柄缓存与 offsets.log 自动压缩/快照）
> 关联：[architecture.md](architecture.md) · [protocol.md](protocol.md) · [message-lifecycle.md](message-lifecycle.md)

存储引擎是 GoMQ 的核心：消息先追加写入磁盘日志，再对外返回持久化确认；内存中的 Topic 注册表、Offset、消费位点都必须能够从磁盘重建。**WAL 是唯一事实来源。**

## 1. 磁盘布局

```
<data_dir>/                                  # broker.data_dir，默认 ./data
├── meta/
│   └── topics.json                          # Topic 元数据（S1）
├── consumer_offsets/
│   └── offsets.log                          # Consumer 提交位点日志（S5）
├── <topic>/
│   ├── partition-0/
│   │   ├── 000001.log                       # Segment 数据文件
│   │   ├── 000001.idx                       # 对应的稀疏索引
│   │   ├── 000002.log
│   │   └── 000002.idx
│   └── partition-1/
│       └── ...
└── __dlq.<topic>/                           # 死信 Topic，与普通 Topic 布局一致（S6）
    └── partition-0/
        └── ...
```

约定：

- `<topic>` 即 Topic 名；Topic 名只允许 `[A-Za-z0-9_][A-Za-z0-9._-]{0,127}` 且不能为 `.` 或 `..`，从源头避免路径穿越。
- Partition 目录固定为 `partition-<id>`，`id` 范围 `[0, partitions)`。
- 内部保留前缀 `__`（如 `__dlq.`）由 Broker 自动创建；用户通过管理接口创建以 `__` 开头的 Topic 返回 `INVALID_TOPIC`，客户端 PUBLISH 向内部 Topic 发布同样返回 `INVALID_TOPIC`（FETCH 仍允许读取 DLQ）。超长源 Topic 的 DLQ 目录使用截断+SHA-256 后缀的紧凑 Topic 名（规则见 `message-lifecycle.md` 第 6.2 节）。
- 文件权限：目录 `0755`，文件 `0644`（部署环境可按需收紧）。
- 所有元数据写入均采用“同目录临时文件 → `fsync` → `rename` → `fsync` 目录”的原子替换流程（Windows 不支持目录句柄 `fsync` 时跳过目录同步，仍执行原子 `rename`）。
- WAL 消息日志不自动删除或压缩 Segment；磁盘写满时发布失败并返回 `STORAGE_ERROR`，绝不静默丢弃消息。运维清理方式在文档中说明，自动保留策略后置。`consumer_offsets/offsets.log` 是固定小 Key 空间的提交位点日志，按第 8.2 节自动压缩为最新位点快照，不会影响消息日志的保留语义。

## 2. Topic 元数据（`meta/topics.json`）

```json
{
  "format_version": 1,
  "topics": [
    {
      "name": "order.created",
      "partitions": 3,
      "created_at": "2026-12-28T08:00:00Z"
    }
  ]
}
```

规则：

- `format_version` 当前固定为 `1`；不认识的版本拒绝启动。
- `topics` 按 `name` 升序保存，保证文件内容确定性。
- 启动时若 `meta/topics.json` 不存在：视为首次启动，Broker 以空 Topic 集合继续。
- 若文件存在但 JSON 非法、版本不支持、Topic 名非法、Partition 数越界或存在重名：**启动失败**并返回明确错误。
- **创建 Topic 的顺序**：
  1. 校验名称、Partition 数、是否重名（内存中）；
  2. 原子写入新的 `topics.json`（先落盘元数据）；
  3. 创建各 `partition-<id>` 目录；
  4. 更新内存注册表。
  若步骤 3 失败，尝试用旧快照回滚 `topics.json` 并返回错误。
- 启动时按元数据为每个 Topic 补齐缺失的 Partition 目录（目录创建幂等）。
- 磁盘上存在但元数据未登记的 Topic 目录不会被加载（视为孤儿目录，v1 不自动删除）。
- v1.0 不支持删除 Topic，因此不存在“删除元数据与删除目录”的一致性问题。
- 元数据文件是 Topic/Partition 生命周期的唯一来源；消息日志是 Offset 范围的唯一来源。

## 3. 消息记录格式（Log Record v1）

所有字段大端序。每条消息在 Partition 日志中连续存储，从不原地修改：

| 字段 | 类型 | 长度 | 说明 |
|---|---|---:|---|
| Magic | uint32 | 4 | `0x474D5152`（ASCII `"GMQR"`） |
| Version | uint8 | 1 | 记录格式版本，固定 `1` |
| Flags | uint16 | 2 | 保留，v1 必须为 0 |
| Length | uint32 | 4 | 从 `Offset` 到 `Value` 末尾的字节数（不含 CRC） |
| Offset | uint64 | 8 | 分区内单调递增、连续，从 0 开始 |
| Timestamp | int64 | 8 | 持久化时间戳，Unix 毫秒 |
| MessageIDLen | uint32 | 4 | 业务消息 ID 字节数（0..256） |
| KeyLen | uint32 | 4 | Key 字节数 |
| ValueLen | uint32 | 4 | Value 字节数 |
| HeaderCount | uint16 | 2 | Header 数量（0..64） |
| Headers | 变长 | — | 连续 `HeaderCount` 个 Header：`KeyLen(u16) + ValueLen(u32) + Key + Value` |
| MessageID | bytes | MessageIDLen | 业务消息 ID，可为空 |
| Key | bytes | KeyLen | 路由 Key，可为空 |
| Value | bytes | ValueLen | 消息体 |
| CRC32C | uint32 | 4 | Castagnoli CRC32，覆盖本记录 CRC 之前的全部字节 |

尺寸计算：

- `Length = 30 + headersBytes + MessageIDLen + KeyLen + ValueLen`
- `headersBytes = Σ(6 + headerKeyLen + headerValueLen)`
- 整条记录字节数 = `45 + headersBytes + MessageIDLen + KeyLen + ValueLen`
- 单条消息大小约束：`headersBytes + MessageIDLen + KeyLen + ValueLen <= broker.max_message_size`；`Length` 合法范围为 `[30, 30 + max_message_size]`；Header Key 1..64 字节且不重复，记录内 Header 总数不超过 64（用户发布时最多 48 个且不得以 `gomq-` 开头，其余名额供 DLQ 元数据使用）。
- `Offset` 由 Partition Writer 分配；必须满足 `Offset == 上一条.Offset + 1`，首条为 0。
- CRC32C 校验范围：从本记录第 0 字节（Magic）到 Value 最后一个字节。

## 4. Segment

- 每个 Partition 由若干 Segment 组成，文件名为 6 位十进制编号：`000001.log`、`000002.log`……编号从 1 开始、单调递增、**永不复用**。
- 同一 Partition 同一时刻只有一个活跃 Segment（最高编号）接受追加写。
- **滚动条件**：当前活跃 Segment 非空，且追加新记录会超过 `storage.segment_size` 时，滚动到下一个编号。
- **滚动顺序**：创建新 Segment 文件 → 写入初始内容（首条记录直接写入）前先同步所在目录，然后切换活跃写入目标；旧 Segment 在切换前完成刷盘。
- Segment 的 Offset 范围不单独持久化：启动恢复时从各 Segment 首尾记录扫描得出（`first_offset`、`last_offset`）。
- Segment 编号必须连续；出现缺号（如存在 `000001.log` 与 `000003.log` 而缺少 `000002.log`）视为存储损坏，启动失败。

## 5. 稀疏索引（Sparse Index）

每个 Segment 对应一个同名 `.idx` 文件：

```
Header（8 字节）: Magic "GMQI"(4) | Version u8=1 | Reserved[3]=0
Entry（16 字节）: Offset u64 | Position u64      # 重复 N 次
```

- `Position` 是对应 `.log` 文件中记录起始字节偏移。
- 索引写入策略：首条记录一定建索引；之后当新记录起始位置 `>= 上次索引位置 + storage.index_interval` 时追加一条索引（默认 `index_interval = 4096`）。
- 索引条目按 `Offset` 与 `Position` 严格递增。
- **索引是可重建的派生数据，不是事实来源**：启动时校验头部与条目（偏移/位置范围、单调性、位置处记录 Offset 是否一致）；缺失、截断、损坏或与实际日志不一致时，通过扫描 `.log` 重建并原子替换。
- 查找流程：在内存的 Segment 列表中按 `LastOffset` 二分定位 `Offset` 所属 Segment（跳过恢复后可能出现的空尾部 Segment）→ 在 `.idx` 中二分查找最后一个 `entry.Offset <= Offset` → 从 `entry.Position` 顺序扫描至目标 Offset。读取端为每 Partition 缓存最多 8 个只读 Segment `.log`/`.idx` 句柄（引用计数 + 空闲 LRU 淘汰，`Close` 清理），日志读取使用独立 `SectionReader` 而不共享文件游标；索引可容忍尾部不完整，读取时以 `.log` 校验为准。

## 6. 刷盘策略

| 策略 | 行为 | 语义 |
|---|---|---|
| `sync` | 每个发布批次写入后立即 `fsync` 受影响的活跃 Segment，完成后返回成功响应 | 可靠性优先 |
| `batch` | Partition Writer 聚合多个写请求，在达到 `storage.flush_interval` 或批次大小时统一写入并 `fsync` 一次，完成后统一响应；采用组提交 | 性能与可靠性平衡 |

规则：

- `broker.max_message_size`、`storage.segment_size`、`storage.flush_interval` 的合法值由配置校验保证。
- 只有写入字节完整落到文件且完成对应刷盘（`sync` 每条；`batch` 对应批次）后，才可向 Producer 返回成功。
- `async` 策略在 v1.0 不实现；配置为 `async` 时启动校验失败并提示 v1.0 仅支持 `sync` 和 `batch`。
- `fsync` 或写入失败时：不得返回成功；该 Partition 立即进入粘性写失败状态（`ErrStorageFailed`），失败批次不推进高水位、不对外可见；该批及后续所有写入立即返回错误，协议层映射为 `STORAGE_ERROR`（`MESSAGE_TOO_LARGE` 单独映射，不暴露内部路径）。失败分区不再接受写入，需要重启并走恢复流程。
- Segment 滚动时先对旧 Segment 的 `.log` 与 `.idx` 执行 `fsync` 并关闭文件，再创建新 Segment、同步所在目录并切换写入目标；批次跨滚动时，旧段在切换前已落盘，最终活跃段在该批次返回前完成 `fsync`。
- Segment 滚动、文件创建后必须保证目录项持久化（`fsync` 所在目录，Windows 除外）。

## 7. 恢复流程（Recovery）

Broker 启动时按以下顺序恢复，任一步骤不可修复即**失败退出**（fail fast），日志包含 topic、partition、segment 文件与字节位置：

```
Load topics.json
      │
      ▼
Ensure directory layout
      │
      ▼
For each topic / partition:
  List segments (check numbering continuity)
  Scan each .log sequentially:
    Validate Magic / Version / Length bounds / Offset continuity
    Verify CRC32C
    Classify error: incomplete tail vs corruption
  Repair incomplete tail (truncate to last valid record end)
  Compute nextOffset = last valid offset + 1
  Validate or rebuild each .idx
      │
      ▼
Replay consumer_offsets/offsets.log
  Check committed offset <= partition high watermark
      │
      ▼
Broker Ready
```

### 7.1 不完整尾部 vs 数据损坏

| 情况 | 判定 | 处理 |
|---|---|---|
| 恰好读到文件末尾且处于记录边界 | 正常结束 | 无需处理 |
| 最后一条记录在最后一个 Segment 中不完整：完整前缀存在且 `Length` 合法，但 EOF 时尚未读满声明的记录字节（含 CRC）；或末尾剩余字节不足固定前缀，且已出现的 Magic / Version / Flags 合法 | **合法的不完整尾部**（写入中断/断电撕裂） | 将文件截断到最后一条完整记录的结束位置并 `fsync`；该记录从未被确认，因此不违反持久化承诺 |
| 最后一个 Segment 末尾前缀已出现 Magic / Version / Flags 但字段非法，或 `Length` 字段不在 `[30, 30+max_message_size]` 范围 | 损坏 | 启动失败 |
| CRC32C 校验失败（记录长度完整但校验不符） | 损坏 | 启动失败，禁止截断 |
| Magic / Version / Flags 不符 | 损坏 | 启动失败 |
| Offset 不连续（跳号、回退、重复） | 损坏 | 启动失败 |
| 不完整尾部出现在非最后一个 Segment | 损坏（后续仍有数据） | 启动失败 |
| 损坏位置之后仍存在更多字节（中间损坏） | 损坏 | 启动失败 |
| Segment 编号缺号 | 损坏 | 启动失败 |

> 原则：**只自动修复位于日志最末尾、物理上不完整、且从未对外确认的记录**；任何完整长度校验失败或中间损坏都不做猜测性截断。

### 7.2 恢复后的状态

- 每个 Partition 的 `nextOffset = 最后一个有效记录的 Offset + 1`（空分区为 0），高水位与 `nextOffset` 一致。
- 内存中的 Segment 描述（`id`、`base_offset`、`last_offset`、`size`）由扫描结果重建。
- 活跃 Segment 为编号最大的 Segment。
- 截断修复先对 `.log` 执行 `Truncate` 并 `fsync`；随后校验该 Segment 的 `.idx`，若索引条目指向被截断区域或与实际日志不一致则原子重建。
- 恢复日志：每个既有分区输出一条结构化 `partition log recovered`，字段包含 `topic`、`partition`、`segments`、`records`、`next_offset`、`truncated_bytes`、`indexes_rebuilt`、`recovery_duration`；Broker 启动完成日志 `broker started` 同样附带整体 `recovery_duration`。恢复失败输出 `partition log recovery failed`（含 `topic`、`partition`、`error` 与 `recovery_duration`），`Broker.Start` 输出 `broker start failed` 并返回错误，进程以非零状态退出。
- 恢复阶段不修改损坏的中间数据，不静默跳过损坏记录；错误信息包含 Segment 文件名与字节位置。

## 8. Consumer Offset 日志（`consumer_offsets/offsets.log`）

记录同一 Consumer Group 在 `(Topic, Partition)` 上的**连续提交位点**（下一条待确认的起始 Offset）：

### 8.1 记录格式

| 字段 | 类型 | 长度 | 说明 |
|---|---|---:|---|
| Magic | uint32 | 4 | `0x474D514F`（ASCII `"GMQO"`） |
| Version | uint8 | 1 | 固定 `1` |
| Reserved | [3]byte | 3 | 必须为 0 |
| Length | uint32 | 4 | 从 `GroupLen` 到 `Topic` 末尾的字节数 |
| GroupLen | uint16 | 2 | Group 名长度 |
| TopicLen | uint16 | 2 | Topic 名长度 |
| Partition | int32 | 4 | 分区 ID |
| Offset | uint64 | 8 | 提交位点（下一条待确认的 Offset） |
| Timestamp | int64 | 8 | 提交时间（Unix 毫秒） |
| Group | bytes | GroupLen | Group 名（UTF-8） |
| Topic | bytes | TopicLen | Topic 名（UTF-8） |
| CRC32C | uint32 | 4 | 覆盖本记录 CRC 之前的全部字节 |

`Length = 24 + GroupLen + TopicLen`；整条记录 = `40 + GroupLen + TopicLen` 字节。

### 8.2 写入与恢复规则

- 仅当某个 `(Group, Topic, Partition)` 的**连续水位前进**时，才追加一条新记录；记录的是新的 `CommittedOffset`（下一条待确认位置）。
- 追加由单个 writer goroutine 组提交：并发 ACK 合并为一次写入与一次 `fsync`（每个调用方仍等待自身记录持久化后才返回），随后才更新内存最新位点；写入或 `fsync` 失败时不更新内存位点、尝试回滚文件到追加前长度，并进入粘性失败状态（后续追加继续失败，协议层映射为 `STORAGE_ERROR`）。
- 仅在消费者会话内存中记录的“乱序已 ACK”不会持久化：崩溃后它们会重新投递（At-least-once 允许重复，不允许丢失）。
- 恢复：顺序扫描 `offsets.log`，校验 Magic/Version/Length/CRC；同一 `(Group, Topic, Partition)` 以**最后一条**记录为准（禁止 Offset 回退：恢复时若后一条小于前一条视为损坏）。
- 尾部不完整（最后一条记录字节不足）→ 截断到上一条完整记录末尾；中间损坏或 CRC 错误 → 启动失败。
- 恢复后的 `CommittedOffset` 必须 `<=` 对应分区高水位（`nextOffset`）；否则视为不一致，启动失败。
- 引用的 Group/Topic/Partition 不存在时视为损坏，启动失败。
- **压缩/快照**：writer 在追加成功后检查 `offsets.log` 文件大小与冗余记录数（默认阈值：文件不小于 4 MiB 且至少 1024 条已被后续记录覆盖）。达到阈值时按 `(Group, Topic, Partition)` 排序生成每个 Key 最新位点的完整合法快照（保留该 Key 最新一条记录的 Timestamp），写入同目录 `offsets.log.compact.tmp` 并 `fsync`，随后原子重命名覆盖 `offsets.log`、同步目录并重新打开写句柄；成功响应不会被压缩阻塞，后续请求在压缩完成后继续处理。替换前失败保留原日志并退避重试；替换后目录同步或重新打开失败会使 writer 进入粘性失败状态。无论替换前后崩溃，磁盘上都是合法的旧日志或完整快照，恢复扫描、重复 Key 单调校验与尾部截断规则保持不变。

## 9. 崩溃一致性不变量

任何时刻进程被强制终止并重启后，以下不变量必须成立：

1. 已向 Producer 返回成功的消息，必然能在对应 Partition 的 `.log` 中完整读到（CRC 正确）。
2. 已向 Consumer 返回的 `CommittedOffset`，重启后不会回退到更小的值（除非 `offsets.log` 本身损坏并导致启动失败）。
3. 未持久化的 ACK / 未确认消息可以重新投递，允许重复，不允许丢失。
4. 日志中不出现“中间有洞”的数据：截断只发生在最后一个 Segment 的末尾。
5. 索引、内存高水位、Topic 列表都是可重建数据；与 WAL/元数据不一致时以 WAL 与 `topics.json` 为准重建或失败退出。

## 10. 实现进度与阶段占位

- S3 已实现（`internal/storage`）：
  - `record.go`：Log Record v1 编解码与 CRC32C，空 Key、最大消息、Header 校验、截断记录区分（`ErrIncompleteRecord`）与损坏识别（`ErrCorruptRecord` / `ErrCRCMismatch`）。
  - `segment.go` / `index.go`：6 位编号 Segment 扫描与连续性校验、稀疏索引格式（`GMQI`）、打开时索引校验（头部、单调性、位置范围、位置处记录 Offset 一致性）与缺失/损坏/不一致时的原子重建、查找时容忍索引尾部不完整。
  - `wal.go`：每 Partition 独立写 Actor（Channel 接收请求）、`sync` 每请求刷盘与 `batch` 组提交（达到 `producer.batch_size` 或等待 `storage.flush_interval` 后统一刷盘一次）、Segment 滚动、严格读路径（稀疏索引定位起始 Segment/位置后顺序扫描并校验 CRC 与 Offset 连续）、粘性写失败语义、`Close` 排空已接收请求并同步/关闭文件。
  - 读路径优化（`wal.go` / `readcache.go` / `record.go` / `segment.go`）：每 Partition 缓存最多 8 个只读 Segment `.log`/`.idx` 句柄（引用计数 + 空闲 LRU 淘汰；所有句柄占用时使用临时句柄），读日志通过 `io.SectionReader` + 复用缓冲读取而不共享文件游标；起始 Segment 使用 `LastOffset` 二分定位并兼容恢复后的空尾部活跃 Segment；`ReadRecord` 直接返回其新建缓冲的字段视图避免解码二次拷贝（公开 `DecodeRecord` 仍返回独立拷贝）；`TotalSize` 由写路径原子计数维护。
  - S3 启动打开既有分区时扫描并校验全部记录与索引（clean open）。
- S4 已实现（`internal/storage` / `internal/broker` / `tests/recovery`）：
  - `record.go` / `segment.go`：最后 Segment 合法不完整尾部（含截断正文/CRC 与合法字段的部分前缀）检测、截断到最后完整记录边界并 `fsync`；前缀已出现字段损坏、`Length` 越界、完整记录 CRC 错误、中间损坏、非最后 Segment 不完整、Segment 缺号均 fail fast，并报告段文件名与字节位置。
  - `wal.go`：Recovery 统计 `truncated_bytes`、`indexes_rebuilt`、`records`、`segments`、`next_offset`、`recovery_duration` 并输出结构化日志（成功与失败路径）；恢复后重建 Segment 元数据、`nextOffset` 与高水位，截断后可继续追加且 Offset 连续。
  - `index.go` / `segment.go`：尾部截断后若既有 `.idx` 指向被截断区域则按扫描结果原子重建；截断后为空的最后 Segment 可正常打开并接受首条记录。
  - `broker`：启动时把 topic/partition/logger 传入分区恢复流程，`broker started` 附带整体 `recovery_duration`；损坏数据使 `Start` 返回带位置信息的错误并转为 `Stopped`。
  - `tests/recovery`：真实 Broker 子进程写入过程中随机时刻强制终止（Unix `SIGKILL` / Windows `TerminateProcess`）连续 20 轮，重启后验证所有已确认消息零丢失且 Offset 连续。
- S5 已实现（`internal/storage` / `internal/broker`）：
  - `offsets.go`：`consumer_offsets/offsets.log` 的 `GMQO` v1 记录编解码（Group/Topic 名称校验、Partition 范围、CRC32C、尾部截断与损坏分类）、`OpenOffsetsLog` 顺序恢复与同 Key 位点单调校验（回退视为损坏并报告字节位置）、合法不完整尾部截断并 `fsync`、`Append` 由单 writer 组提交（一次写入与一次 `fsync` 后仅更新成功批次的内存最新位点，写/同步失败回滚并粘性失败）、达到阈值时原子压缩为最新位点快照（见 8.2 节）、`Lookup`/`Entries`/`Close`。
  - `broker`：`Start` 在打开分区 WAL 后打开 `offsets.log`，逐条校验引用的 Topic/Partition 存在且 `CommittedOffset <= 高水位`，任何不一致或损坏使启动失败并关闭已打开资源；`Shutdown` 先停止空闲 consumer janitor，再关闭各分区日志与 offsets 日志；Consumer Group 状态（Owner、In-flight、乱序 ACK、连续位点）位于 `internal/broker/consumer.go`，空闲无引用状态由 janitor 清理但 committed 位点保留在 `offsets.log` 并按需重载。
- S6：DLQ 复用普通 Topic 日志与记录格式（带 DLQ 元数据 Header，见消息生命周期文档）。