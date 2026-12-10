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
- 当前请求不携带日志条目，用作心跳消息；Follower 接受当前或更新任期的请求后会转为 Follower 并重置选举超时。
- Leader 收到更高任期的响应后更新任期并退回 Follower。响应的成功状态目前不改变复制进度。
- 日志前缀校验、日志复制和提交索引尚未实现。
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

校验 Leader、单个 Follower 和任期，并根据单向基础网络延迟创建请求事件。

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
        std::uint64_t term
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

表示 Leader 发给单个 Follower 的 AppendEntries 请求。当前仅作为空日志心跳使用。

```cpp
class AppendEntriesRequestEvent final : public scheduler::Event {
public:
        const std::uint64_t term;
        const NodeId leader_id;
        const NodeId follower_id;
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
};
```

两种派生事件均在构造时通过 `scheduler::Event` 基类接收并保存调度器、节点集合、网络名称及选举超时参数。

[返回索引](#接口索引)
