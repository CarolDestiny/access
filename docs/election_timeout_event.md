# 选举超时事件 API

头文件：[election_timeout_event.hpp](../include/election_timeout_event.hpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **发送** | [`send_election_timeout`](#send_election_timeout) | 创建并调度选举超时事件 |
| **处理** | [`handle_election_timeout`](#handle_election_timeout) | 处理选举超时事件 |
| **事件** | [`ElectionTimeoutEvent`](#electiontimeoutevent) | 携带选举超时数据及运行接口 |

## 调用约定

- `send_election_timeout` 校验节点编号，按种子、节点编号和 generation 生成确定性超时时间，并将事件加入调度器。
- `handle_election_timeout` 接收基类 `scheduler::Event`，将其转换为 `ElectionTimeoutEvent` 后处理；无效事件或无法调度后续事件时返回 `false`。
- 事件通过基类保存调度器、节点集合及网络配置的引用；这些对象必须比排队中的事件存活更久。
- 有效超时使节点任期递增、转为 Candidate、自投票，并向其他节点发送 RequestVote 请求；过期超时或 Leader 的超时不改变状态。

## 接口详情

### 发送

#### `send_election_timeout`

根据节点计时器代数计算超时时间，创建 `ElectionTimeoutEvent` 并安排到调度器。

```cpp
[[nodiscard]] bool send_election_timeout(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        NodeId node,
        std::uint64_t generation
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收新事件的调度器。 |
| `nodes` | 模拟中的节点状态集合，必须在事件处理期间保持有效。 |
| `network_name` | 当前场景使用的网络名称，必须在事件处理期间保持有效。 |
| `election_timeout_min` | 选举超时下限。 |
| `election_timeout_max` | 选举超时上限。 |
| `seed` | 生成确定性超时时刻的随机种子。 |
| `node` | 超时所属节点编号。 |
| `generation` | 节点当前计时器版本。 |

**返回值**：成功安排事件时返回 `true`；节点编号无效或调度失败时返回 `false`。

### 处理

#### `handle_election_timeout`

处理选举超时；事件类型由基类编号和派生类型共同验证。

```cpp
[[nodiscard]] bool handle_election_timeout(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 选举超时事件的基类引用。 |

**返回值**：事件处理成功或超时已过期时返回 `true`；事件无效、任期或 generation 溢出、后续事件调度失败时返回 `false`。

### 事件

#### `ElectionTimeoutEvent`

表示指定节点在虚拟时刻 `at` 触发的选举超时，并通过基类保留处理所需的运行接口。

```cpp
class ElectionTimeoutEvent final : public scheduler::Event {
public:
        ElectionTimeoutEvent(
                scheduler::SimTime at,
                NodeId node,
                std::uint64_t generation,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept;

        const NodeId node;
        const std::uint64_t generation;
};
```

| 参数 | 说明 |
| --- | --- |
| `at` | 选举超时发生的虚拟时刻。 |
| `node` | 发生超时的节点编号。 |
| `generation` | 该节点选举计时器的版本号。 |
| `scheduler` | 事件处理期间使用的调度器。 |
| `nodes` | 事件处理期间使用的节点状态集合。 |
| `network_name` | 后续 RequestVote 消息使用的网络名称。 |
| `election_timeout_min` | 重排选举超时时使用的下限。 |
| `election_timeout_max` | 重排选举超时时使用的上限。 |
| `seed` | 重排选举超时时使用的随机种子。 |

**返回值**：无。

[返回索引](#接口索引)
