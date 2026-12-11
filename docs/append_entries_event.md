# AppendEntries 事件 API

头文件：[append_entries_event.hpp](../include/append_entries_event.hpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **发送** | [`send_heartbeat_timeout`](#send_heartbeat_timeout) | 立即安排 Leader 的首次心跳 |
|  | [`send_append_entries`](#send_append_entries) | 向一个 Follower 创建并调度 AppendEntries 请求 |
| **处理** | [`handle_append_entries`](#handle_append_entries) | 处理 AppendEntries 请求或响应 |
|  | [`handle_heartbeat_timeout`](#handle_heartbeat_timeout) | 处理心跳定时事件 |
| **事件** | [`HeartbeatTimeoutEvent`](#heartbeattimeoutevent) | 周期触发 Leader 心跳 |
|  | [`AppendEntriesRequestEvent`](#appendentriesrequestevent) | 携带单目标请求数据 |
|  | [`AppendEntriesResponseEvent`](#appendentriesresponseevent) | 携带单目标响应数据 |

## 调用约定

- 每次调用 `send_append_entries` 只指定一个 Follower，并创建一个独立请求事件；向多个 Follower 发送时，应逐个调用。
- Leader 获得多数票后立即安排心跳事件；每次心跳到期后，为每个其他节点分别调度 AppendEntries，并按配置的心跳间隔安排下一次事件。
- `handle_append_entries` 只接收基类 `scheduler::Event`，按集中事件编号识别请求或响应，再转换为对应派生类型。
- 请求对每个 Follower 独立发送，携带 `previous_index`、`previous_term`、待追加的日志项及 `leader_commit`；空日志项请求作为心跳使用。
- Follower 校验前缀后追加条目，拒绝与已有前缀不匹配的请求；若未提交后缀在同索引任期冲突，则替换冲突后缀。已提交日志不会被覆盖。
- 成功响应携带匹配索引；Leader 更新该 Follower 的 `next_index` 和 `match_index`，失败时回退 `next_index` 并重试。
- Leader 收到更高任期的响应时退为 Follower，并重新安排选举超时。
- Leader 在当前任期日志复制到多数节点后推进 `commit_index`；后续 AppendEntries 携带该提交位置，Follower 据此推进自己的提交位置。状态机应用尚未实现。
- 事件通过基类保存调度器、节点集合及网络名称的引用；这些对象必须比排队中的事件存活更久。

## 接口详情

### 发送

#### `send_heartbeat_timeout`

立即将当前 Leader 的首次心跳事件加入调度器；后续心跳由事件处理函数按配置间隔重排。

```cpp
[[nodiscard]] bool send_heartbeat_timeout(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        std::chrono::milliseconds heartbeat_interval,
        NodeId leader_id,
        std::uint64_t term
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收心跳事件的调度器。 |
| `nodes` | 模拟中的节点状态集合，必须在事件处理期间保持有效。 |
| `network_name` | 当前场景使用的网络名称，必须在事件处理期间保持有效。 |
| `election_timeout_min` | Follower 接受心跳后重置选举计时器使用的下限。 |
| `election_timeout_max` | Follower 接受心跳后重置选举计时器使用的上限。 |
| `seed` | 生成选举超时时刻的随机种子。 |
| `heartbeat_interval` | 后续心跳之间的虚拟时间间隔，必须大于零。 |
| `leader_id` | 当前 Leader 的节点编号。 |
| `term` | Leader 当前任期。 |

**返回值**：心跳事件成功加入调度器时返回 `true`；Leader、任期或参数无效，或调度失败时返回 `false`。

#### `send_append_entries`

校验 Leader、单个 Follower、任期和前缀数据，并根据单向基础网络延迟创建请求事件。

```cpp
[[nodiscard]] bool send_append_entries(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        NodeId leader_id,
        NodeId follower_id,
        std::uint64_t term,
        std::uint64_t previous_index,
        std::uint64_t previous_term,
        std::vector<NodeState::LogEntry> entries,
        std::uint64_t leader_commit
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收新事件的调度器。 |
| `nodes` | 模拟中的节点状态集合，必须在事件处理期间保持有效。 |
| `network_name` | 当前场景使用的网络名称，必须在事件处理期间保持有效。 |
| `election_timeout_min` | 接受请求后重置选举计时器使用的下限。 |
| `election_timeout_max` | 接受请求后重置选举计时器使用的上限。 |
| `seed` | 生成选举超时时刻的随机种子。 |
| `leader_id` | 当前 Leader 的节点编号。 |
| `follower_id` | 本次请求唯一的目标 Follower。 |
| `term` | 请求所属任期，必须等于 Leader 当前任期。 |
| `previous_index` | 待追加条目之前的日志索引，0 表示空前缀。 |
| `previous_term` | 前缀位置对应的日志任期；空前缀时为 0。 |
| `entries` | 本次发送给该 Follower 的日志条目序列；心跳时为空。 |
| `leader_commit` | Leader 当前提交索引，不能超过 Leader 本地日志长度。 |

**返回值**：请求成功加入调度器时返回 `true`；参数无效、网络延迟不可用或调度失败时返回 `false`。

### 处理

#### `handle_heartbeat_timeout`

检查 Leader 的角色与任期，为每个其他节点分别安排 AppendEntries 请求，并安排下一次心跳。

```cpp
[[nodiscard]] bool handle_heartbeat_timeout(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 心跳定时事件的基类引用。 |

**返回值**：处理成功或事件对应的 Leader 已过期时返回 `true`；事件无效或后续事件无法安排时返回 `false`。

#### `handle_append_entries`

处理由 `EventId` 标识的请求或响应，并验证相应派生类型。

```cpp
[[nodiscard]] bool handle_append_entries(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | AppendEntries 请求或响应的基类引用。 |

**返回值**：事件处理成功时返回 `true`；事件类型或节点编号无效、后续事件无法安排时返回 `false`。

### 事件

#### `HeartbeatTimeoutEvent`

表示 Leader 的一次心跳定时到期。事件携带 Leader、任期和周期时长。

```cpp
class HeartbeatTimeoutEvent final : public scheduler::Event {
public:
        const NodeId leader_id;
        const std::uint64_t term;
        const std::chrono::milliseconds heartbeat_interval;
};
```

#### `AppendEntriesRequestEvent`

表示 Leader 发给单个 Follower 的 AppendEntries 请求，可携带空日志心跳或待复制日志项。

```cpp
class AppendEntriesRequestEvent final : public scheduler::Event {
public:
        const std::uint64_t term;
        const NodeId leader_id;
        const NodeId follower_id;
        const std::uint64_t previous_index;
        const std::uint64_t previous_term;
        const std::vector<NodeState::LogEntry> entries;
        const std::uint64_t leader_commit;
};
```

#### `AppendEntriesResponseEvent`

表示单个 Follower 对请求的响应。

```cpp
class AppendEntriesResponseEvent final : public scheduler::Event {
public:
        const std::uint64_t term;
        const NodeId leader_id;
        const NodeId follower_id;
        const bool success;
        const std::uint64_t match_index;
};
```

两种派生事件均在构造时通过 `scheduler::Event` 基类接收并保存调度器、节点集合、网络名称及选举超时参数。

[返回索引](#接口索引)
