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

## 阶段 2：P1 边界缺陷修复

1. DLQ 边界：
   - 长 Topic 名生成 DLQ 名超过 128 字节时采用可预测的截断/哈希方案，或明确返回可识别错误并保留重试状态；
   - DLQ 附加元数据导致消息超过 `broker.max_message_size` 时执行预算控制/截断错误信息或返回明确错误，避免临界大小消息无法死信且状态被破坏。
2. SDK Client：
   - 分离网络调用与关闭锁，保证阻塞长轮询期间 `Close` 可及时中断；
   - 超时/取消后标记连接 broken 并重建或关闭底层连接，避免迟到响应造成 request id mismatch；
   - `PublishBatch` 返回已成功记录的 offsets 与逐条结果，不因部分失败丢弃成功信息。
3. `gomqctl`：
   - 默认 ClientID 加入随机后缀，避免并发运行互相 Fencing。
4. HTTP 与管理接口：
   - 补齐 `ReadTimeout`/`WriteTimeout`/`IdleTimeout`；
   - 内部错误不向响应泄露本地路径；统一 JSON 404/405 响应；
   - 明确并实现内部 `__` Topic 的发布保护策略（保留受控的 DLQ 运维读取能力）。
5. 进程健壮性：
   - Prometheus HTTP 服务异常退出通知主进程，触发优雅关闭或以非零状态退出。

## 阶段 3：性能优化与可观测性治理

1. 读路径：Segment 读句柄/游标缓存，减少每次 FETCH 的重复 open/index lookup；评估记录解码拷贝优化。
2. `PartitionLog.TotalSize` 原子计数，避免每次发布在锁下遍历所有 Segment。
3. `offsets.log` 压缩/快照策略，控制长期运行文件增长，同时保持恢复与回归检测语义。
4. 指标与内存治理：限制失败路径/消费组标签基数，清理空闲 consumer 状态，处理未使用的 `producer.batch_timeout` 配置（接入或明确移除）。
5. 重新运行完整 Benchmark 矩阵并与 v1.0.0 结果对比，更新 `docs/benchmark.md` 与 `docs/benchmark-results.json`；完成全量测试、`-race` 和 Docker 冒烟验证。

## 阶段 4：发布收尾

- 更新 CHANGELOG、README 与协议/存储文档中受影响的说明。
- 确认无新增第三方依赖、无本机路径/密钥泄露。
- 按主题整理提交并推送到 `origin/main`，等待验收后再评估是否发布 v1.0.1。
