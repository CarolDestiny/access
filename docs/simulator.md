# 模拟器 API

头文件：[simulator.hpp](../include/simulator.hpp) · 命名空间：`raftsim`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **模拟器** | [`init`](#init) | 初始化指定场景 |
|  | [`exec`](#exec) | 运行本场模拟的事件循环 |
| **观测** | [`set_event_observer`](#set_event_observer) | 设置可选的事件观察器 |

## 调用约定

- 调用 [`init`](#init) 前，先通过 `raftsim::config::onload` 加载配置。
- 每次运行前调用 `init()`；同一个 `Simulator` 可以重新初始化。
- `exec()` 正常停止后返回校验结果，最终多数复制检查只计入存活节点，多数门槛仍按配置的集群大小计算。
- `crash_leader` 可按 `after_committed_writes` 或 `at_ms` 触发，每项故障最多触发一次。定时触发时若没有存活 Leader，则跳过该项故障。宕机节点不恢复，保留已有日志，但不再处理收到的消息或定时器；此前已发出的消息仍可送达存活节点。
- `crash_node` 使用相同的宕机规则，但目标由配置中的 `node` 指定。`at_ms` 到时处理内部事件；`after_committed_writes` 达到阈值后直接执行。目标已宕机时跳过；目标当时是 Leader 时计入重选测量。
- `partition` 可按 `at_ms` 或 `after_committed_writes` 触发。以消息送达时间为准，在分区开始（含）至 `duration_ms` 到期（不含）期间双向丢弃跨组消息；有重叠分区时，任一生效分区阻断链路即丢弃。组内通信和节点定时器照常运行。到期后只恢复连通，不重置节点，也不补发已丢弃的消息。
- 模拟器为每个节点保存一个封装的 `NodeState`，记录选举状态、日志条目、提交索引、已应用索引，以及 Leader 使用的日志复制进度。日志协议索引从 1 开始；索引 0 表示空前缀。
- 初始化时，Simulator 调用 [`send_election_timeout`](election_timeout_event.md#send_election_timeout) 为每个节点安排选举超时。
- Simulator 根据集中定义的 `EventId` 分发事件；协议处理由 [选举超时事件](election_timeout_event.md)、[RequestVote 事件](request_vote_event.md)和 [AppendEntries 事件](append_entries_event.md)模块完成。
- 选举超时使节点转为 Candidate、任期递增并投票给自身；generation 用于忽略过期超时。Candidate 通过 RequestVote 请求事件向其他节点请求投票；请求和响应按[网络投递延迟](network_delay.md)安排。节点每个任期最多投一票，Candidate 收到多数票后转为 Leader。
- Leader 当选后启动心跳；AppendEntries 可携带待复制的日志。参见 [AppendEntries 事件 API](append_entries_event.md)。
- Simulator 初始化时依据 workload 的 `writes` 和 `interval_ms` 预先安排 [WorkloadWriteEvent](workload_write_event.md)。客户端初始挂靠节点 `0`；若挂靠节点宕机，后续请求改挂到编号最小的存活节点。本地写请求立即处理，跨节点请求和响应按网络拓扑调度。重定向目标已宕机或写请求尚未送达便因目标宕机被丢弃时，请求进入积压队列。已被原 Leader 接收但结果不明的请求不会自动重发。
- `current_leader` 找不到可达 Leader 或已有积压时，以及客户端收到 `leader_unknown` 或 `stale_redirect` 时，请求进入客户端 FIFO 队列。分区不改变客户端挂靠位置；被分区丢弃的写请求和指向隔离节点的重定向可进入积压，丢失的响应不会触发重发。挂靠节点收到可达 Leader 的有效 AppendEntries，或挂靠节点作为 Leader 触发心跳定时事件时，队首请求依次重新投递。请求成功调度后出队，每次初始化清空队列。
- 已提交日志推进到 `last_applied` 的状态机应用尚未实现。
- 投票节点会拒绝日志更旧的候选人；比较规则见 [RequestVote 事件 API](request_vote_event.md)。跨节点消息的抖动随机序列在每次初始化时用配置种子重置；节点定时器不使用网络抖动。

## 接口详情

### 模拟器

#### `init`

按场景名称读取已加载配置，并初始化本场模拟。

```cpp
[[nodiscard]] bool init(
        std::string_view scenario_name
);
```

| 参数 | 说明 |
| --- | --- |
| `scenario_name` | 已加载配置中存在的场景名称。 |

**返回值**：场景配置可用且初始化成功时返回 `true`；配置未加载或场景不存在时返回 `false`。

#### `exec`

运行事件循环，直到遇到 stop 事件或事件处理失败。

```cpp
[[nodiscard]] bool exec(
        RaftValidationResult& out
);

[[nodiscard]] bool exec(
        SimulationResult& out
);
```

| 参数 | 说明 |
| --- | --- |
| `out` | 正常结束时接收校验结果；使用 `SimulationResult` 时还接收重选耗时和分区恢复结果。执行失败时保持不变。 |

`SimulationResult::reelection_time` 是首次实际 Leader 崩溃到存活节点在更高任期首次当选的虚拟耗时；未测到时为空。`logs_consistent_after_heal` 仅在配置的分区均已触发并恢复、且场景结束时全部存活节点的已提交日志前缀一致时为 `true`。未提交尾部不参与比较。

**返回值**：正常停止并完成校验时返回 `true`，各项检查是否通过由 `out` 报告。尚未成功初始化、事件处理失败、校验输入无效或队列提前变空时返回 `false`。

### 观测

#### `set_event_observer`

设置随后初始化和执行时使用的观察器。观察器由调用方持有，必须在使用期间保持有效，不得修改模拟状态。

```cpp
void set_event_observer(
        scheduler::ScheduleObserver* observer
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `observer` | 接收事件和处理细节的观察器；传入 `nullptr` 关闭观测。 |

**返回值**：无。

[返回索引](#接口索引)
