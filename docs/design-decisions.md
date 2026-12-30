# 设计决策记录（Design Decisions）

> 状态：v1.0 基线（S1 冻结）。每条决策记录“背景 → 决策 → 影响”。修改决策必须先更新本文件并说明原因。

## D1 单节点优先，不做分布式

- **背景**：集群、Raft、跨节点复制会把项目复杂度提升一个量级，且 v1.0 的核心价值是讲清楚单机消息可靠性。
- **决策**：v1.0 只实现单节点 Broker；接口与磁盘布局为后续扩展留出空间，但不写任何集群代码。
- **影响**：功能可完整闭环、可验证；不宣称高可用。

## D2 追加写 WAL，而不是内存队列

- **背景**：内存队列无法演示持久化、重放与位点恢复，技术深度有限。
- **决策**：每个 Partition 使用追加写日志（Segment 文件）+ 稀疏索引；内存状态均视为可重建的派生数据。
- **影响**：实现成本更高，但可支持崩溃恢复、Replay、可量化 Benchmark。

## D3 二进制记录格式：大端序 + 固定头 + CRC32C

- **背景**：需要自描述、可校验、可演进的磁盘格式，且不引入序列化框架。
- **决策**：记录格式见 [storage.md](storage.md) 第 3 节；所有整数大端序；CRC32C 覆盖整条记录（除末尾 CRC 自身）；`Version` 独立演进。
- **影响**：编解码代码需严格单测（边界长度、截断、损坏）；格式一旦冻结，后续只能追加字段并升版本。

## D4 每 Partition 独立 Writer + 组提交

- **背景**：多个 Goroutine 直接争抢同一磁盘写锁会导致锁竞争和顺序难保证。
- **决策**：每个 Partition 有一个串行写入执行单元（Channel 接收发布请求），跨 Partition 并行；`batch` 策略下按 `flush_interval`/批大小做组提交（一次 `fsync` 响应一批）。
- **影响**：单分区顺序天然清晰；需要正确处理 Writer 退出、Channel 关闭与背压。

## D5 稀疏索引是可重建派生数据

- **决策**：每个 Segment 配 `.idx`（`Offset → Position`，每 `index_interval` 字节一条）；读取时二分定位再局部扫描；索引缺失/损坏/不一致时扫描 `.log` 重建。
- **影响**：减少索引损坏带来的不可用；恢复时间随日志量增长，v1.0 可接受。
- **S7 实现说明**：为降低小批量 FETCH 的分配与索引读取成本，稀疏索引查找改为固定 16 字节栈缓冲的 `ReadAt` 二分查找（`O(log n)`，仍严格校验 Header、忽略尾随不完整条目并遵守 `Position < maxSize` 与 `Offset <= target` 约束）；Segment 日志读取复用 `sync.Pool` 中的 64 KiB `bufio.Reader`。

## D6 ACK 与提交位点分离：只提交连续水位

- **背景**：乱序 ACK 下按最大 ACK 推进会永久跳过未确认消息。
- **决策**：内存维护乱序 `Acked` 集合与连续水位；只有水位前进才追加 `offsets.log` 并 `fsync`；乱序已 ACK 不持久化，崩溃后重投。
- **影响**：语义为 At-least-once；提交记录的写入次数显著少于 ACK 次数。

## D7 静态分配 + 单 Owner 租约，不做动态 Rebalance

- **背景**：完整消费者组协调协议（Join/Sync/Heartbeat/Rebalance）复杂度高，且与“单节点、可解释”目标不匹配。
- **决策**：Consumer 显式 FETCH 声明分区；每 `(Group, Topic, Partition)` 单 Owner；连接断开/空闲超时释放；同 ClientID 重连 Fencing 接管；所有权不持久化，Offset 持久化。
- **影响**：客户端需自行规划分区分配；消费者重启后自动收回分区；不支持无缝扩缩容。

## D8 At-least-once，不宣称 Exactly-once

- **决策**：发布成功 = 持久化成功；消费未确认可重投；业务消费者必须幂等；v1.0 不做事务与幂等 Producer。
- **影响**：需要在文档与 README 中明确语义边界，避免过度承诺。

## D9 顺序阻塞重试 + DLQ 先写后提交

- **背景**：重试若跳过原消息继续消费，会破坏顺序与位点语义；DLQ 与原 Offset 无法跨 Topic 原子提交。
- **决策**：失败消息在分区内退避重试，期间暂停该分区新消息拉取；超过上限先写 DLQ 并持久化，再把原 Offset 视为已确认推进水位；允许 DLQ 重复，不允许丢失。
- **影响**：毒消息会暂时阻塞分区（Head-of-line），换取顺序与至少一次语义的清晰可验证。
- **S6 实现说明**：重试计数 `Attempt` 与 `RetryPending` 只保存在对应 `(Group, Topic, Partition)` 内存中（断连/Fencing/重启后清空并按首次投递重投）；退避到期不依赖后台调度 Goroutine，由 FETCH 长轮询按最近退避/可见性截止时间唤醒；同一分区并发乱序 NACK 时可保留多条重试记录，FETCH 仅重投 Offset 最小的一条并暂停新消息。DLQ Topic `__dlq.<topic>` 首次需要时创建并沿用原 Partition ID；DLQ 追加复用目标分区 WAL Writer 并按其刷盘策略持久化；只有 DLQ 写入成功后才追加 `offsets.log` 提交原 Offset。任一步失败保持内存状态不变，允许重试产生重复 DLQ 记录（幂等键见 `message-lifecycle.md` 第 6.3 节）。

## D10 Producer 超时不确定性与 MessageID 定位

- **决策**：PUBLISH 成功仅在持久化后返回；超时可能已写入；Broker 不按 MessageID 去重；MessageID 作为可选字段贯穿协议与存储，供业务幂等与未来幂等 Producer 预留。
- **影响**：调用方需知晓超时语义；后续版本扩展幂等 Producer 无需破坏格式。

## D11 元数据原子写 + WAL 事实来源

- **决策**：`topics.json` 采用临时文件 + `fsync` + `rename` + 目录 `fsync`；创建 Topic 先写元数据再建目录，失败回滚元数据；日志/索引/高水位等从 WAL 扫描重建。
- **影响**：需要处理 Windows 目录 `fsync` 差异；恢复逻辑必须覆盖尾部不完整与中间损坏两类场景。

## D12 刷盘策略 v1 只做 sync / batch

- **决策**：`sync` 每批 `fsync`；`batch` 组提交；`async` 在配置校验阶段明确拒绝（提示 v1.0 不支持）。
- **影响**：避免“Write 成功但未持久化”的模糊语义；吞吐上限受磁盘 `fsync` 能力约束。

## D13 双平面通信：TCP 数据面 + HTTP 控制面

- **决策**：高频消息走 TCP 自定义二进制帧（长度前缀 + CRC32C）；管理/监控走 `net/http` REST；Prometheus 指标独立 `/metrics`；v1.0 无认证，默认仅绑定回环地址。
- **影响**：不引入 Web/RPC 框架；公网暴露前需在后续版本补认证鉴权。
- **S8 实现说明**：`internal/httpapi` 用标准库 `net/http` 方法+路径分发实现 health/brokers/topics/consumers/metrics 六组端点（严格 JSON、统一错误体、无第三方路由框架）；Prometheus 指标注册在独立 `prometheus.Registry`，由独立端口 Server 暴露，与 HTTP 管理 API 分层；`Broker` 与 `network.Server` 通过 nil-safe `SetMetrics` 注入指标，未启用指标时不产生额外监听。Docker Compose 默认将宿主端口绑定到 `127.0.0.1`，并允许用 `GOMQ_TCP_PORT`/`GOMQ_HTTP_PORT`/`GOMQ_METRICS_PORT` 覆盖宿主映射以规避端口占用。完整端到端验证见 `development-plan.md` 的 S8/G8 记录。

## D14 故障注入前置到各阶段，S7 只做综合验收

- **背景**：如果把故障测试都堆到 S7，存储与位点设计问题会到后期才暴露。
- **决策**：S2 测断连/半包/畸形帧；S3 测写入失败/CRC/滚动；S4 测强杀/尾部损坏/中间损坏；S5 测乱序 ACK/断连/位点恢复；S6 测重试中断（断连/Fencing/重启 Attempt 重置）/DLQ 重复（DLQ 写入后 offsets 失败）/DLQ 写入失败状态保持/正常消息顺序；S7 做综合故障注入、Race、Goroutine 泄漏验收与 pprof 修正。
- **影响**：每阶段测试工作量增加，但返工风险显著降低。
- **S7 实现说明**：六类故障注入的统一测试矩阵与证据记录在 [testing.md](testing.md)；`Server.Shutdown` 明确“停止接收新连接/新请求 → 取消长轮询 → 关闭空闲连接 → 排空已进入处理器的请求并写回响应 → 等待连接 Goroutine 退出”，连接写请求使用独立于服务关闭信号的连接 Context，避免关闭时取消在途发布/确认；pprof Heap/CPU 分析定位到小批量 FETCH 读路径的整索引文件读取解析与 64 KiB 缓冲分配，改为 `ReadAt` 二分索引查找、`bufio.Reader` 池化与输出预分配（Heap 分配字节约下降 86.6%，读耗时持平，剩余系统调用热点记录为 S8 后续优化项）。

## D15 Benchmark 标准化

- **背景**：孤立的 `msg/s` 数字没有解释价值。
- **决策**：Benchmark 固定测试矩阵与报告字段，结果写入 `docs/benchmark.md` 并附硬件与运行参数。

| 维度 | 取值 |
|---|---|
| 消息大小 | 100 B、1 KB、10 KB |
| Producer 并发 | 1、10、50、100 |
| 持久化策略 | Memory（仅内存对照）、Sync、Batch Sync |
| 批量大小 | 10、50、100 条 |
| 运行方式 | 预热后持续运行固定时长（避免短时峰值误导），每项至少 3 轮取中位数 |
| 指标 | 生产端吞吐（msg/s、MB/s）、生产端响应延迟 P50/P95/P99、消费端端到端延迟 P50/P95/P99（从消息 Timestamp 到消费确认）、CPU、内存、磁盘吞吐/IOPS、Goroutine 数 |

- **影响**：压测脚本（`cmd/benchmark` 或 `tests/benchmark`）需支持参数化与结果输出；报告必须注明机器配置、磁盘类型、消息大小与刷盘策略。
- **S8 实现说明**：`cmd/benchmark` 完整执行 108 个矩阵单元（3 种消息大小 × 4 种并发 × 3 种策略 × 3 种批量），每单元预热 100ms 后测量 500ms、重复 3 轮取中位数；`memory` 为进程内队列对照基线，`sync`/`batch` 走真实 TCP Broker + WAL。为在本机 Windows 环境获得可测的批次合并效果，Benchmark 配置显式设置 `storage.flush_interval=2ms`、`producer.batch_size=<当前 batch>`、`broker.max_message_size=4MiB`、`metrics.enabled=false` 并写明在报告中。结果、环境与观察见 [benchmark.md](benchmark.md)，原始每轮数据见 `benchmark-results.json`；同时提供 `scripts/benchmark.sh` 与 `scripts/benchmark.ps1` 一键脚本。

## D16 依赖最小化

- **决策**：外部依赖只允许 `gopkg.in/yaml.v3` 与 `github.com/prometheus/client_golang`；其他全部使用 Go 标准库；不引入 gin、cobra、viper、zap、gRPC、Redis、MySQL、Kafka 等。
- **影响**：代码量增加（配置覆盖、CLI、日志都自己接标准库），但依赖面、构建体积与供应链风险最小，技术展示更纯粹。
- **S8 结果**：`go.mod` 直接外部依赖仅 `gopkg.in/yaml.v3 v3.0.1` 与 `github.com/prometheus/client_golang v1.23.2`，无其他直接依赖；Benchmark、HTTP API、Docker、CI 脚本均使用标准库。

## D17 配置优先级与严格校验

- **决策**：优先级 `默认值 < YAML 文件 < 环境变量 < 启动参数`；YAML 拒绝未知字段；所有参数在启动前统一校验，错误聚合后一次性输出明确字段路径；`sync_policy=async`、端口冲突、`max_backoff < initial_backoff` 等直接拒绝启动。
- **影响**：错误配置快速失败；测试需覆盖优先级与非法配置矩阵。

## 20. 待决策/后续版本

- 数据保留（Retention）与 Segment 清理策略：v1.5。
- `offsets.log` 压缩/快照：v1.5。
- 动态 Rebalance、延迟消息、消息压缩、认证鉴权：v1.5 计划。
- 多节点集群、复制、故障转移、幂等 Producer：v2.0 评估，不在 v1.0 范围。