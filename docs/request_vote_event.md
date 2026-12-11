# RequestVote 事件 API

头文件：[request_vote_event.hpp](../include/request_vote_event.hpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **发送** | [`send_request_vote`](#send_request_vote) | 创建并调度 RequestVote 请求 |
| **处理** | [`handle_request_vote`](#handle_request_vote) | 处理 RequestVote 请求或响应 |
| **事件** | [`RequestVoteRequestEvent`](#requestvoterequestevent) | 携带投票请求数据 |
|  | [`RequestVoteResponseEvent`](#requestvoteresponseevent) | 携带投票响应数据 |

## 调用约定

- `send_request_vote` 校验候选节点、目标节点和任期，按[网络投递延迟](network_delay.md)安排请求事件。
- `handle_request_vote` 只接收基类 `scheduler::Event`，按集中事件编号识别请求或响应，再转换为对应派生类型。
- 处理请求时，节点每个任期最多投一票；授予投票后会更新选举计时器 generation 并安排新的超时。
- 处理响应时，候选人只统计当前任期内获准的票；收到多数票后转为 Leader。集合用于避免重复计票。
- 请求携带发送时的候选人日志末项。投票节点先比较末项任期，任期相同再比较索引；候选人日志更旧时拒绝投票。空日志的末项任期和索引均为 `0`。
- 收到更高任期的请求或响应时，节点更新任期并退为 Follower。原 Leader 退位后会重新安排选举超时，即使该请求被拒票；原本已有计时器的 Follower 不会因拒票而重置计时器。
- 事件通过基类保存调度器、节点集合及网络名称的引用；这些对象必须比排队中的事件存活更久。

## 接口详情

### 发送

#### `send_request_vote`

校验请求并根据[网络投递延迟](network_delay.md)创建 RequestVote 请求事件。

```cpp
[[nodiscard]] bool send_request_vote(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        NodeId candidate_id,
        NodeId target_id,
        std::uint64_t term
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收新事件的调度器。 |
| `nodes` | 模拟中的节点状态集合，必须在事件处理期间保持有效。 |
| `network_name` | 当前场景使用的网络名称，必须在事件处理期间保持有效。 |
| `election_timeout_min` | 投票获准后重置选举计时器使用的下限。 |
| `election_timeout_max` | 投票获准后重置选举计时器使用的上限。 |
| `seed` | 生成选举超时时刻的随机种子。 |
| `candidate_id` | 请求投票的候选节点。 |
| `target_id` | 接收投票请求的节点。 |
| `term` | 请求所属任期，必须等于候选节点当前任期。 |

**返回值**：请求成功加入调度器时返回 `true`；参数无效、网络延迟不可用或调度失败时返回 `false`。

### 处理

#### `handle_request_vote`

处理由 `EventId` 标识的请求或响应，并验证相应派生类型。

```cpp
[[nodiscard]] bool handle_request_vote(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | RequestVote 请求或响应的基类引用。 |

**返回值**：事件处理成功或事件对当前节点状态无影响时返回 `true`；事件类型或节点编号无效、后续事件无法安排时返回 `false`。

### 事件

#### `RequestVoteRequestEvent`

表示候选节点向目标节点请求投票。

```cpp
class RequestVoteRequestEvent final : public scheduler::Event {
public:
        const std::uint64_t term;
        const NodeId candidate_id;
        const NodeId target_id;
        const std::uint64_t last_log_term;
        const std::uint64_t last_log_index;
};
```

| 字段 | 说明 |
| --- | --- |
| `term` | 候选人发起选举的任期。 |
| `candidate_id` | 发出请求的候选节点。 |
| `target_id` | 接收请求的投票节点。 |
| `last_log_term` | 请求发出时，候选人最后一条日志的任期。 |
| `last_log_index` | 请求发出时，候选人最后一条日志的索引。 |

#### `RequestVoteResponseEvent`

表示投票节点对候选节点请求的响应。

```cpp
class RequestVoteResponseEvent final : public scheduler::Event {
public:
        const std::uint64_t term;
        const NodeId candidate_id;
        const NodeId voter_id;
        const bool vote_granted;
};
```

两种派生事件均在构造时通过 `scheduler::Event` 基类接收并保存调度器、节点集合、网络名称及选举超时参数。

[返回索引](#接口索引)
