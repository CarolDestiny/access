# 模拟器 API

头文件：[simulator.hpp](../include/simulator.hpp) · 命名空间：`raftsim`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **模拟器** | [`init`](#init) | 初始化指定场景 |
|  | [`exec`](#exec) | 运行本场模拟的事件循环 |

## 调用约定

- 调用 [`init`](#init) 前，先通过 `raftsim::config::onload` 加载配置。
- 每个 `Simulator` 实例运行一场实验；需要运行多个场景时，为每个场景创建独立实例。
- `exec()` 在 stop 事件结束循环，或事件处理失败时返回。
- 模拟器为每个节点保存一个封装的 `NodeState`，记录选举状态、日志条目、提交索引、已应用索引，以及 Leader 使用的日志复制进度。日志协议索引从 1 开始；索引 0 表示空前缀。
- 初始化时，Simulator 调用 [`send_election_timeout`](election_timeout_event.md#send_election_timeout) 为每个节点安排选举超时。
- Simulator 根据集中定义的 `EventId` 分发事件；协议处理由 [选举超时事件](election_timeout_event.md)、[RequestVote 事件](request_vote_event.md)和 [AppendEntries 事件](append_entries_event.md)模块完成。
- 选举超时使节点转为 Candidate、任期递增并投票给自身；generation 用于忽略过期超时。Candidate 通过 RequestVote 请求事件向其他节点请求投票；响应按网络基础延迟投递。节点每个任期最多投一票，Candidate 收到多数票后转为 Leader。
- Leader 当选后立即启动心跳定时事件；每次到期时，Simulator 通过事件模块为每个 Follower 分别安排一个 AppendEntries 请求，并按配置间隔安排下一次心跳。AppendEntries 当前不包含日志条目；Follower 接受后更新任期、保持 Follower 角色并重置选举超时。日志复制尚未实现。
- Simulator 初始化时依据 workload 的 `writes` 和 `interval_ms` 预先安排 [WorkloadWriteEvent](workload_write_event.md)。客户端挂靠节点 `0`，本地写请求立即处理，跨节点请求和响应按网络拓扑调度。收到重定向时，客户端按提示重发请求。
- `current_leader` 找不到 Leader 或已有积压时，以及客户端收到 `leader_unknown` 或 `stale_redirect` 时，请求进入客户端 FIFO 队列。挂靠节点收到当前 Leader 的 AppendEntries，或挂靠节点作为 Leader 触发心跳定时事件时，队首请求依次重新投递。请求成功调度后出队，每次初始化清空队列。
- 已提交日志推进到 `last_applied` 的状态机应用尚未实现。
- 当前投票请求尚未比较日志新旧，也未应用网络 jitter。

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
[[nodiscard]] bool exec();
```

**返回值**：处理 stop 事件并正常结束时返回 `true`；尚未成功初始化、事件队列在 stop 之前变空或事件处理失败时返回 `false`。

[返回索引](#接口索引)
