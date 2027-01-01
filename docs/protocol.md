# GoMQ 通信协议（v1）

> 状态：v1.0 基线（S1 冻结）
> 关联：[architecture.md](architecture.md) · [storage.md](storage.md) · [message-lifecycle.md](message-lifecycle.md)

GoMQ 采用**双平面**通信：

- **数据面（Data Plane）**：TCP + 自定义长度前缀二进制帧，承载 PUBLISH / FETCH / ACK 等高频消息传输。
- **控制面（Control Plane）**：HTTP REST，负责健康检查、Topic/Consumer 查询与运维管理；Prometheus 指标通过独立 `/metrics` 暴露。

## 1. 数据面 TCP 协议

### 1.1 编码约定

- 所有多字节整数均为**大端序（Big-Endian）**。
- `u8 / u16 / u32 / u64 / i32 / i64`：固定长度无符号/有符号整数。
- `String`：`u16 字节长度 + UTF-8 字节`，无结尾 `\0`；长度 0 表示空字符串。
- `Bytes`：`u32 字节长度 + 原始字节`；长度 0 表示空。
- `HeaderList`：`u16 count`（0..64），随后 `count` 个 Header；每个 Header = `Key(String，1..64 字节) + Value(Bytes)`。不接受重复的 Header Key。
  - 用户通过 PUBLISH 发送的 Header 最多 48 个，且 Key 不得以保留前缀 `gomq-` 开头（违反返回 `INVALID_REQUEST`）；预留的 Header 名额供 Broker 写入 DLQ 元数据（见 [message-lifecycle.md](message-lifecycle.md) 第 6 节）。
- 结构体字段按文档顺序连续编码，**无对齐填充**。

### 1.2 帧格式

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-------------------------------+-------+-----------+---------------+
|          Magic "GMQ1"         | Ver   | FrameType |   Command     |
+-------------------------------+-------+-----------+---------------+
|     Flags     |                 RequestID                           |
+---------------+---------------------------------------------------+
|                        BodyLength                               |
+---------------------------------------------------------------+
|                         Body (BodyLength bytes)               |
+---------------------------------------------------------------+
|                     CRC32C (4 bytes)                          |
+---------------------------------------------------------------+
```

| 字段 | 类型 | 偏移 | 长度 | 说明 |
|---|---|---:|---:|---|
| Magic | 4 字节 | 0 | 4 | ASCII `"GMQ1"`：`0x47 0x4D 0x51 0x31` |
| Version | u8 | 4 | 1 | 协议版本，当前固定 `1` |
| FrameType | u8 | 5 | 1 | `1 = Request`，`2 = Response` |
| Command | u16 | 6 | 2 | 命令码，见 1.3 |
| Flags | u16 | 8 | 2 | 保留字段，发送方 MUST 置 0，接收方忽略未知位 |
| RequestID | u32 | 10 | 4 | 客户端在连接内单调递增生成；Response 原样回显；无法关联时为 0 |
| BodyLength | u32 | 14 | 4 | Body 字节数（不含头部与 CRC） |
| Body | bytes | 18 | BodyLength | 命令体 |
| CRC32C | u32 | 18+BodyLength | 4 | Castagnoli CRC32，覆盖从 Magic 到 Body 末尾的全部字节 |

- 头部固定 **18 字节**，帧总长 = `22 + BodyLength`。
- 校验和算法：`crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))`。

### 1.3 命令码

| Command | 名称 | 方向 | 说明 |
|---:|---|---|---|
| `0x0001` | CONNECT | C→S / S→C | 建立会话（必须是连接上的第一个命令） |
| `0x0002` | PUBLISH | C→S / S→C | 发布单条或一批消息 |
| `0x0003` | FETCH | C→S / S→C | 拉取消息（支持长轮询） |
| `0x0004` | ACK | C→S / S→C | 确认消息 |
| `0x0005` | NACK | C→S / S→C | 上报消费失败，触发重试或 DLQ |
| `0x0006` | HEARTBEAT | C→S / S→C | 心跳，续期会话与分区租约 |
| `0x0007` | PING | C→S / S→C | 连通性探测，允许在 CONNECT 之前使用 |
| `0x00FF` | ERROR | S→C | 协议级错误响应 |

### 1.4 统一响应包络

所有 `FrameType = Response` 且 `Command != ERROR` 的 Body：

| 字段 | 类型 | 说明 |
|---|---|---|
| Status | u16 | 状态码，`0` 表示成功，其余见 1.5 |
| StatusMessage | String | 人类可读错误说明；成功时为空 |
| Payload | bytes | 命令专属响应体；`Status != 0` 时为空 |

`Command = ERROR` 的响应只包含 `Status + StatusMessage`，用于无法按正常命令响应的场景（畸形帧、版本不支持、未知命令等）。

### 1.5 状态码

| 值 | 名称 | 含义 |
|---:|---|---|
| 0 | OK | 成功 |
| 1 | INVALID_REQUEST | 请求参数或 Body 编码非法 |
| 2 | INVALID_FRAME | 帧头/长度/CRC 非法 |
| 3 | UNSUPPORTED_VERSION | 协议版本不支持 |
| 4 | FRAME_TOO_LARGE | 帧长度超过限制 |
| 5 | UNKNOWN_COMMAND | 未知命令码 |
| 6 | NOT_CONNECTED | 尚未 CONNECT |
| 7 | ALREADY_CONNECTED | 重复 CONNECT |
| 8 | INVALID_TOPIC | Topic 名或 Partition 数非法（含客户端向内部 `__` Topic 发布） |
| 9 | TOPIC_NOT_FOUND | Topic 不存在 |
| 10 | TOPIC_ALREADY_EXISTS | Topic 已存在（管理接口使用） |
| 11 | INVALID_PARTITION | Partition 超出范围 |
| 12 | PARTITION_OWNED_BY_OTHER | 分区已被同组其他活跃消费者持有 |
| 13 | NOT_PARTITION_OWNER | 当前连接不是该分区的 Owner |
| 14 | OFFSET_OUT_OF_RANGE | Offset 不在可读取范围 |
| 15 | INVALID_ACK_OFFSET | ACK 的 Offset 非法或不在在途集合中 |
| 16 | MESSAGE_TOO_LARGE | 单条消息超过 `broker.max_message_size` |
| 17 | STORAGE_ERROR | 存储写入/刷盘/读取失败 |
| 18 | INTERNAL_ERROR | Broker 内部错误 |
| 19 | TIMEOUT | 操作超时 |
| 20 | NOT_RUNNING | Broker 未处于运行状态 |
| 21 | NOT_IMPLEMENTED | 命令/能力在当前版本尚未实现（保留给未来扩展；v1.0 S6 起全部命令已实现） |

### 1.6 帧解析与错误处理

1. 读固定 18 字节头部；读取不足按连接关闭处理。
2. 校验 Magic / Version：不符时尽力回送 `ERROR(UNSUPPORTED_VERSION / INVALID_FRAME)`（RequestID=0）并**关闭连接**。
3. 校验 BodyLength：`MaxFrameSize = broker.max_message_size + 65536`；若 `22 + BodyLength > MaxFrameSize`，回送 `ERROR(FRAME_TOO_LARGE)` 并**关闭连接**（无法安全跳过未知长度数据）。
4. 读取 Body + CRC，校验 CRC32C；不符时回送 `ERROR(INVALID_FRAME)`（RequestID 取自已解析头部，可信时）并**关闭连接**。
5. 版本支持：仅 `Version == 1`；其他版本回送 `ERROR(UNSUPPORTED_VERSION)` 并关闭连接。
6. 未知 Command：回送 `ERROR(UNKNOWN_COMMAND)`，保持连接。
7. 粘包/拆包：连接读循环基于 `io.ReadFull` 按帧边界读取，天然支持多帧粘连与半包；连接写使用独立写队列串行化，避免多 Goroutine 并发写同一连接。
8. 超时：握手阶段（CONNECT 前）读超时 10s；连接建立后空闲超时为 `consumer.session_timeout`（默认 30s），客户端应至少每 `session_timeout / 3` 发送一次 HEARTBEAT；单次写超时 10s。
9. 任意畸形帧导致的错误关闭都会触发连接清理：释放所有权、清理在途记录、回收 Goroutine。

### 1.7 连接状态

```
NEW ──CONNECT(成功)──▶ CONNECTED ──断开/超时/协议错误──▶ CLOSED
```

- `NEW` 状态只接受 `CONNECT` 与 `PING`；其他命令返回 `NOT_CONNECTED`。
- 重复 `CONNECT` 返回 `ALREADY_CONNECTED`。
- `CONNECTED` 状态再次 `CONNECT` 不重置会话。
- 连接断开（检测到 EOF/RST/写失败/空闲超时）后：立即释放该连接持有的全部分区所有权，并清除相关在途记录；未 ACK 消息由后续 Owner 重新拉取。

> **阶段性说明（S6 已落地）**：S3 已将分区日志替换为磁盘 WAL + Segment + 稀疏索引；S4 已实现启动恢复（自动截断最后一个 Segment 的合法不完整尾部，中间损坏/CRC 错误拒绝启动并报告位置）；S5 已实现 Consumer Group 静态所有权、有限 In-flight 窗口、乱序 ACK 连续水位与 `consumer_offsets/offsets.log` 持久化恢复；S6 已实现 NACK 消费失败上报、每分区顺序退避重试、超限转入自动创建的 `__dlq.<topic>` 与 DLQ 元数据 Header：第 `n` 次 NACK 且 `n <= retry.max_retries` 时进入 RetryPending 并暂停该分区新消息拉取，`n > retry.max_retries` 时先写入 DLQ 再提交原 Offset。发布/刷盘/读取/offsets/DLQ 失败返回 `STORAGE_ERROR`，单条消息超过 `max_message_size` 返回 `MESSAGE_TOO_LARGE`。重试与崩溃窗口语义见 [message-lifecycle.md](message-lifecycle.md) 第 6 节。

## 2. 命令体定义

### 2.1 CONNECT（0x0001）

请求 Body：

| 字段 | 类型 | 说明 |
|---|---|---|
| ClientID | String | 客户端标识，1..128 字节；Consumer 的成员标识即 ClientID |
| Role | u8 | `0 = Producer`，`1 = Consumer`，`2 = Both` |
| ClientInfo | String | 可选客户端信息（如 `gomq-client/0.x`） |

响应 Payload：

| 字段 | 类型 | 说明 |
|---|---|---|
| BrokerID | u32 | `broker.id` |
| ServerVersion | String | Broker 版本号 |
| SessionTimeoutMs | u32 | 会话/空闲超时（毫秒） |
| VisibilityTimeoutMs | u32 | 在途消息可见性超时（毫秒） |
| MaxMessageSize | u32 | 单条消息最大字节数 |
| MaxFrameSize | u32 | 最大帧长（`22 + BodyLength` 上限） |

### 2.2 PUBLISH（0x0002）

请求 Body：

| 字段 | 类型 | 说明 |
|---|---|---|
| Count | u32 | 消息条数，`1..1000`，且整帧不得超过 `MaxFrameSize` |
| Records | PublishRecord × Count | 见下 |

`PublishRecord`：

| 字段 | 类型 | 说明 |
|---|---|---|
| Topic | String | 目标 Topic |
| Partition | i32 | `>= 0` 显式指定；`-1` 表示按 Key 哈希路由 |
| MessageID | Bytes | 可选业务消息 ID（0..256 字节）；Broker 不要求唯一、不去重 |
| Key | Bytes | 可选路由 Key（0..65535 字节） |
| Value | Bytes | 消息体 |
| Headers | HeaderList | 可选消息属性（用户最多 48 个，Key 不得以 `gomq-` 开头） |
| Timestamp | i64 | 客户端时间（Unix 毫秒）；`0` 表示由 Broker 使用接收时间 |

单条消息大小限制：`MessageID + Key + Value + Headers 编码后字节数 <= broker.max_message_size`，超出则该条返回 `MESSAGE_TOO_LARGE`。

Topic 保护：客户端 PUBLISH 的目标 Topic 不得以内部保留前缀 `__` 开头（例如 `__dlq.*`），违反时该条返回 `INVALID_TOPIC`；DLQ 等内部 Topic 仍允许通过 FETCH 受控读取用于消费与审计。

分区路由规则（`Partition == -1`）：

- Key 非空：`fnv32a(Key) % partitionCount`。
- Key 为空：在 `[0, partitionCount)` 内轮询（round-robin）。

响应 Payload（`Status = OK` 时）：

| 字段 | 类型 | 说明 |
|---|---|---|
| Count | u32 | 与请求一致 |
| Results | PublishResult × Count | 见下 |

`PublishResult`：

| 字段 | 类型 | 说明 |
|---|---|---|
| Status | u16 | 单条结果状态码 |
| Partition | i32 | 实际写入的 Partition（失败时为 -1） |
| Offset | u64 | 分配的 Offset（失败时为 0） |
| Timestamp | i64 | 持久化时间戳（Unix 毫秒，失败时为 0） |

语义：

- **PUBLISH 成功响应仅在该消息满足当前 `storage.sync_policy` 的持久化条件之后返回。**
- 若整帧解析失败，返回包络 `Status = INVALID_REQUEST`，无 Results。
- 允许部分成功：逐条结果中某条失败（如 `TOPIC_NOT_FOUND`、`MESSAGE_TOO_LARGE`）不影响同帧其他消息的独立结果。
- 若 `STORAGE_ERROR`（写盘/`fsync` 失败），该条及后续未写入条目均失败，Broker 不得对失败消息返回成功。
- 客户端超时后无法判断消息是否已写入，可能产生重复；v1 不提供服务端去重（见 [message-lifecycle.md](message-lifecycle.md) 第 7 节）。

### 2.3 FETCH（0x0003）

请求 Body：

| 字段 | 类型 | 说明 |
|---|---|---|
| Group | String | Consumer Group 名（1..128 字节） |
| Topic | String | Topic 名 |
| Partition | i32 | 分区 ID |
| MaxCount | u32 | 最大返回条数；`0` 使用 `consumer.max_poll_records`；超过 `consumer.max_poll_records` 时按该配置截断 |
| MaxBytes | u32 | 响应消息体总字节软上限；`0` 表示不限制（仍受条数与帧长限制） |
| WaitTimeoutMs | u32 | 长轮询等待毫秒数；`0` 立即返回；服务端上限 30000 |

行为：

- 连接首次对某 `(Group, Topic, Partition)` 发起 FETCH：若分区无 Owner，则当前连接（ClientID）成为 Owner（静态声明式分配）；若 Owner 是其他活跃连接，返回 `PARTITION_OWNED_BY_OTHER`。
- 同组同一 Partition 同一时刻只允许一个 Owner；不同 Group 相互独立。
- FETCH 不推进 `CommittedOffset`；返回消息后，Broker 将这些 Offset 记入该 Group 的 In-flight 表并设置可见性租约（`consumer.visibility_timeout`）。
- 从 `CommittedOffset` 起顺序选择消息，跳过 `Acked` 与仍在可见性租约内的 In-flight；In-flight 窗口（`consumer.max_inflight`）已满时立即返回 `OK, Count = 0`（不阻塞等待 ACK）。
- 存在任意待重试消息（RetryPending）时，暂停返回新消息：未到退避时间则返回空（长轮询在最近退避到期时唤醒）；到期后仅重投待重试集合中 Offset 最小的一条并携带其 `Attempt`，直到该 Offset 被 ACK 或转入 DLQ（S6 实现，见消息生命周期文档）。
- 空闲且 `WaitTimeoutMs > 0` 时挂起等待新消息/可见性到期/ACK 释放/重试到期/超时；超时返回 `OK` 且 `Count = 0`；长轮询期间持续有效的 FETCH 保活 Owner 会话租约。

响应 Payload（`Status = OK`）：

| 字段 | 类型 | 说明 |
|---|---|---|
| CommittedOffset | u64 | 当前连续提交位点（下一条待确认的起始 Offset） |
| HighWatermark | u64 | 分区下一个待分配的 Offset（即已有最大 Offset + 1） |
| Count | u32 | 返回消息条数 |
| Messages | FetchRecord × Count | 按 Offset 升序 |

`FetchRecord`：

| 字段 | 类型 | 说明 |
|---|---|---|
| Offset | u64 | 消息 Offset |
| Timestamp | i64 | 持久化时间戳（Unix 毫秒） |
| Attempt | u16 | 已失败的 NACK 次数；首次投递为 0 |
| MessageID | Bytes | 业务消息 ID（可能为空） |
| Key | Bytes | 消息 Key |
| Value | Bytes | 消息体 |
| Headers | HeaderList | 消息属性 |

### 2.4 ACK（0x0004）

请求 Body：

| 字段 | 类型 | 说明 |
|---|---|---|
| Group | String | Consumer Group 名 |
| Topic | String | Topic 名 |
| Partition | i32 | 分区 ID |
| Count | u32 | 确认条数，`1..1000` |
| Offsets | u64 × Count | 待确认的 Offset |

响应 Payload（`Status = OK`）：

| 字段 | 类型 | 说明 |
|---|---|---|
| CommittedOffset | u64 | 处理完本次 ACK 后的连续提交位点 |

语义：

- 仅分区 Owner 可 ACK，否则返回 `NOT_PARTITION_OWNER`。
- Offset 必须处于 `[CommittedOffset, HighWatermark)`；对已 ACK 的 Offset 重复 ACK 幂等返回 `OK`；已经 `< CommittedOffset` 的重复 ACK（例如提交成功后响应丢失导致重发）同样幂等返回 `OK` 且不改变位点；其他非法 Offset（如 `>= HighWatermark` 或尚未投递、不在 In-flight 且未 Acked）返回 `INVALID_ACK_OFFSET`。
- 一个 ACK 批次内任一 Offset 非法时整批拒绝（不产生部分提交）；Broker 标记已 ACK 并清除对应 In-flight；仅当**连续水位**前进时，追加 Consumer Offset 记录并 `fsync` 后才更新内存位点并返回新的 `CommittedOffset`。并发 ACK 由单 writer 组提交，同一批次共享一次写入与一次 `fsync`，但每个调用方仍等待包含自身记录的那次持久化完成后才收到响应。
- 乱序 ACK 不会越过空洞：例如 `1✓ 2✓ 3✗ 4✓ 5✓`，提交位点仍为 3（下一条待确认），只有 3 被处理后才推进到 6。

### 2.5 NACK（0x0005）

请求 Body：

| 字段 | 类型 | 说明 |
|---|---|---|
| Group | String | Consumer Group 名 |
| Topic | String | Topic 名 |
| Partition | i32 | 分区 ID |
| Offset | u64 | 处理失败的消息 Offset |
| ErrorMessage | String | 失败原因（可空，最长 512 字节） |

响应 Payload（`Status = OK`）：

| 字段 | 类型 | 说明 |
|---|---|---|
| Attempt | u16 | 累计失败次数（含本次，从 1 开始） |
| MaxRetries | u16 | `retry.max_retries` |
| RetryAfterMs | u32 | 下次重投前的退避时间；不再重试时为 0 |
| WillRetry | u8 | `1` = 已安排重试；`0` = 不再重试 |
| DeadLettered | u8 | `1` = 已写入 DLQ；否则 0 |
| CommittedOffset | u64 | 当前连续提交位点 |

语义：

- 仅 Owner 可 NACK，否则返回 `NOT_PARTITION_OWNER`；ErrorMessage 超过 512 字节返回 `INVALID_REQUEST`；Offset 必须处于当前 In-flight 状态，否则返回 `INVALID_ACK_OFFSET`（重复 NACK 已进入重试或已确认的 Offset 同样非法）。
- 第 `n` 次失败（`Attempt = n`）：
  - `n <= MaxRetries`：退避 `min(initial_backoff × 2^(n-1), max_backoff)`，`WillRetry = 1`、`DeadLettered = 0`、`RetryAfterMs` 为退避毫秒数（向上取整），暂停该分区新消息拉取，到期后仅重投该 Offset（`Attempt = n`）。
  - `n > MaxRetries`：将消息写入 `__dlq.<topic>`（同原 Partition ID，附加原 Topic/Partition/Offset/Timestamp/MessageID、Group、错误原因、累计失败次数与 failed-at Header）并按其刷盘策略持久化，然后视原 Offset 为已确认并尝试推进连续水位，`WillRetry = 0`、`DeadLettered = 1`、`RetryAfterMs = 0`。源 Topic 名过长时 DLQ Topic 名采用 `__dlq.<截断前缀>.<SHA-256 前 16 位十六进制>` 的确定性紧凑形式（总长不超过 128 字节）；DLQ 写入按 `broker.max_message_size` 做预算控制，优先保留原 ID/Key/Value 与用户 Header，空间不足时省略可选元数据 Header 或截断错误信息，不因附加元数据使临界大小消息无法死信。
- 写入 DLQ 或 `offsets.log` 失败返回 `STORAGE_ERROR` 且不改变内存状态（原 Offset 仍未确认，后续可重投并可能产生重复 DLQ 记录）；允许 DLQ 重复，不允许原消息丢失。详见 [message-lifecycle.md](message-lifecycle.md) 第 6 节。

### 2.6 HEARTBEAT（0x0006）

- 请求 Body：空。
- 响应 Payload：`ServerTimeMs(i64)`。
- 作用：刷新连接会话空闲计时，并续期该连接持有的分区 Owner 会话租约；单条在途消息的可见性截止时间仍在投递时固定为 `now + consumer.visibility_timeout`，不随心跳延长（心跳只保活会话部分，避免长期不 ACK 的消息无限占用 In-flight 窗口）。
- 连接断开或空闲超时：释放所有权，清除在途、RetryPending 与未提交乱序 ACK；未 ACK 消息后续按首次投递重新投递（Attempt 重置为 0）。

### 2.7 PING（0x0007）

- 请求 Body：空；响应 Payload：空。允许在 CONNECT 之前使用，用于连通性与 RTT 探测。

### 2.8 ERROR（0x00FF）

- FrameType 固定 `Response`；Body = `Status(u16) + StatusMessage(String)`。
- RequestID：若能从已解析帧头取得则回显，否则为 `0`。

## 3. 控制面 HTTP API

监听地址：`broker.host : broker.http_port`（默认 `127.0.0.1:8080`）。v1 不提供认证鉴权，默认仅绑定本机回环地址，禁止直接暴露公网。

通用约定：

- 请求/响应 `Content-Type: application/json`。
- 请求 JSON 中未知字段视为 `400 INVALID_REQUEST`。
- 错误响应统一格式（未匹配路径返回 JSON `404 NOT_FOUND`；已知路径方法不匹配返回 JSON `405 METHOD_NOT_ALLOWED` 并带 `Allow` Header；创建 Topic 等接口的未预期内部错误只返回 `500 INTERNAL_ERROR` / `internal server error`，不泄露本地路径等内部细节）：

```json
{"error":{"code":"TOPIC_ALREADY_EXISTS","message":"topic \"order.created\" already exists"}}
```

- HTTP Server 配置 `ReadHeaderTimeout = 5s`、`ReadTimeout = 10s`、`WriteTimeout = 10s`、`IdleTimeout = 60s`。

| 方法 | 路径 | 说明 | 成功响应 |
|---|---|---|---|
| GET | `/api/v1/health` | 健康检查 | `200 {"status":"ok","broker_id":1}` |
| GET | `/api/v1/brokers` | Broker 信息 | `200 {"broker_id":1,"version":"...","state":"running","topics":3}` |
| POST | `/api/v1/topics` | 创建 Topic；请求 `{"name":"order.created","partitions":3}` | `201 {"name":"order.created","partitions":3,"created_at":"RFC3339"}`；重复 `409 TOPIC_ALREADY_EXISTS` |
| GET | `/api/v1/topics` | Topic 列表 | `200 {"topics":[{...}]}` |
| GET | `/api/v1/topics/{name}` | Topic 详情 | `200 {...}`；不存在 `404 TOPIC_NOT_FOUND` |
| GET | `/api/v1/consumers` | 消费组与提交位点列表（S5 起） | `200 {"groups":[{"name":"order-service","topic":"order.created","offsets":{"0":12}}]}` |
| GET | `/api/v1/metrics` | 指标 JSON 快照（S8） | `200 {"messages_published_total":0,...}` |

Prometheus 指标独立暴露在 `metrics.port`（默认 `9090`）的 `GET /metrics`，文本格式，仅当 `metrics.enabled = true` 时启动。Prometheus HTTP 服务运行期异常退出会通知主进程，触发优雅关闭并以非零状态码退出。标签值有界：非法名称与越界 Partition 归一为 `_invalid`，不存在但格式合法的 Topic 归一为 `_unknown`，消费组标签最多保留 256 个不同合法名称、其余归一为 `_other`。

> **S8 实现说明**：以上端点已全部落地在 `internal/httpapi`，由 `cmd/broker` 在 Broker 进入 Running 后启动，随 Broker 关闭而优雅关闭；`/api/v1/metrics` 返回聚合 JSON 快照，独立 `/metrics` 端口返回 Prometheus 文本格式（含运行时指标与 `gomq_active_connections`、`gomq_active_sessions`、`gomq_storage_bytes`、`gomq_consumer_lag` 等）。

## 4. 兼容性与演进规则

1. `Version` 仅在发生不兼容修改时递增；Broker 对非 `1` 版本返回 `UNSUPPORTED_VERSION`。
2. `Flags` 保留用于未来扩展（如压缩标识），接收方必须忽略未知位。
3. 新命令码使用未占用值；v1 客户端对未知命令返回 `UNKNOWN_COMMAND` 即可。
4. 响应包络 `Payload` 只能在尾部追加新字段；接收方按已知字段解析，剩余字节忽略。
5. 消息记录磁盘格式版本独立演进，规则见 [storage.md](storage.md)。
6. 任何协议变更必须先更新本文件，并在 [design-decisions.md](design-decisions.md) 记录原因。