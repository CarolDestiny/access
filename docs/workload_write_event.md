# Workload 写入事件 API

头文件：[workload_write_event.hpp](../include/workload_write_event.hpp) · 实现：[workload_write_event.cpp](../src/workload_write_event.cpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **发送** | [`send_workload_write`](#send_workload_write) | 按指定虚拟时间安排一次 workload 写入 |
| **处理** | [`handle_workload_write`](#handle_workload_write) | 解析目标并投递客户端写请求 |
| **类型** | [`WorkloadTarget`](#workloadtarget) | 选择请求目标的策略 |
| **事件** | [`WorkloadWriteEvent`](#workloadwriteevent) | 携带 workload 写请求数据 |

## 调用约定

- 每个配置写入对应一个独立 WorkloadWriteEvent；事件拥有请求编号和命令。
- Simulator 初始化时按 `workload.interval_ms * (request_id + 1)` 安排全部写入事件。
- 事件目标策略支持当前 Leader、随机 Follower 和随机节点；默认策略为当前 Leader。
- `current_leader` 找不到 Leader 或已有积压时，Simulator 将本次写入加入客户端 FIFO 队列。
- 客户端默认挂靠节点 `0`。同节点写请求在当前调用中处理，跨节点写请求按网络拓扑调度。
- 请求选择以配置 seed 与 request_id 组合，使同一配置可复现。

## 接口详情

### 类型

#### `WorkloadTarget`

| 值 | 含义 |
| --- | --- |
| `current_leader` | 触发时解析当前 Leader。 |
| `random_follower` | 触发时从非 Leader 节点中随机选择。 |
| `random_node` | 触发时从所有节点中随机选择。 |

### 发送

#### `send_workload_write`

校验请求数据后，将 workload 事件安排在指定虚拟时刻。

```cpp
[[nodiscard]] bool send_workload_write(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        scheduler::SimTime at,
        std::uint64_t request_id,
        std::string command,
        WorkloadTarget target = WorkloadTarget::current_leader
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收新事件的调度器。 |
| `nodes` | 模拟节点状态集合，必须在事件处理期间保持有效。 |
| `network_name` | 当前场景网络名称，必须在事件处理期间保持有效。 |
| `election_timeout_min` | 后续 AppendEntries 请求使用的选举超时下限。 |
| `election_timeout_max` | 后续 AppendEntries 请求使用的选举超时上限。 |
| `seed` | 可复现目标节点选择的随机种子。 |
| `at` | 写入事件的虚拟触发时刻，不能早于 Scheduler 当前时刻。 |
| `request_id` | 客户端写请求编号。 |
| `command` | 写入命令，不能为空。 |
| `target` | 目标解析策略，默认为 `current_leader`。 |

**返回值**：事件成功加入调度器时返回 `true`；参数无效或调度失败时返回 `false`。

### 处理

#### `handle_workload_write`

在 workload 事件处理期间解析目标节点，并按客户端挂靠位置投递写请求。

```cpp
[[nodiscard]] bool handle_workload_write(
        const scheduler::Event& event
);

[[nodiscard]] bool handle_workload_write(
        const scheduler::Event& event,
        std::span<const NodeId> live_nodes,
        NodeId client_node
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | WorkloadWriteEvent 的基类引用。 |
| `live_nodes` | 可用节点 ID；省略时默认为全部节点。 |
| `client_node` | 客户端挂靠节点，必须在 `live_nodes` 中；省略时默认为节点 `0`。 |

**返回值**：事件处理成功时返回 `true`，事件无效或客户端写处理失败时返回 `false`。由 Simulator 负责将待重发的写入加入积压队列。

### 事件

#### `WorkloadWriteEvent`

```cpp
class WorkloadWriteEvent final : public scheduler::Event {
public:
        const std::uint64_t request_id;
        const std::string command;
        const WorkloadTarget target;
};
```

事件基类保存调度器、节点集合及后续 AppendEntries 所需的网络上下文；这些对象必须比排队中的事件存活更久。

[返回索引](#接口索引)
