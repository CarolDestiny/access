# 客户端写事件 API

头文件：[client_write_event.hpp](../include/client_write_event.hpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **发送** | [`send_client_write`](#send_client_write) | 向指定节点调度写请求 |
| **处理** | [`handle_client_write`](#handle_client_write) | 处理服务端收到的写请求 |
|  | [`handle_client_write_response`](#handle_client_write_response) | 处理客户端收到的响应 |
|  | [`respond_to_pending_client_writes`](#respond_to_pending_client_writes) | 调度待发送的写响应 |
| **事件** | [`ClientWriteEvent`](#clientwriteevent) | 携带请求目标和命令 |
|  | [`ClientWriteResponseEvent`](#clientwriteresponseevent) | 携带写请求结果 |
| **类型** | [`ClientWriteResult`](#clientwriteresult) | 区分成功、重定向和失败 |

## 调用约定

- 客户端默认挂靠节点 `0`。同节点通信延迟为 `0 ms`，跨节点通信按拓扑中的方向取值。
- 重发时保留 `request_id` 和命令；成功响应表示日志已提交。
- 调度器、节点集合和网络名称必须比引用它们的事件存活更久。

## 接口详情

### 发送

#### `send_client_write`

向指定节点安排一次客户端写入。

```cpp
[[nodiscard]] bool send_client_write(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        NodeId target_id,
        std::uint64_t request_id,
        std::string command,
        NodeId client_node = default_client_node,
        std::optional<std::uint64_t> redirected_term = std::nullopt
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收事件的调度器。 |
| `nodes` | 模拟中的节点状态集合。 |
| `network_name` | 当前场景的网络名称。 |
| `election_timeout_min` | 选举超时下限。 |
| `election_timeout_max` | 选举超时上限。 |
| `seed` | 模拟使用的随机种子。 |
| `target_id` | 请求目标节点编号。 |
| `request_id` | 客户端请求编号。 |
| `command` | 写入命令，不能为空。 |
| `client_node` | 客户端挂靠节点编号。 |
| `redirected_term` | Leader 提示对应的任期；首次投递时为空。 |

**返回值**：事件调度成功时返回 `true`；参数无效或调度失败时返回 `false`。

### 处理

#### `handle_client_write`

处理服务端收到的写请求。非 Leader 可以返回重定向或失败响应。

```cpp
[[nodiscard]] bool handle_client_write(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 客户端写请求的基类引用。 |

**返回值**：事件处理成功时返回 `true`，不表示写入已提交；事件无效或处理失败时返回 `false`。

#### `handle_client_write_response`

处理响应；收到重定向时重新投递同一请求。是否积压失败请求由 Simulator 决定。

```cpp
[[nodiscard]] bool handle_client_write_response(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 客户端写响应的基类引用。 |

**返回值**：响应处理成功时返回 `true`；响应无效或无法重新调度时返回 `false`。

#### `respond_to_pending_client_writes`

为已提交写入安排成功响应；节点退位时，为无法确认提交结果的写入安排 `leadership_lost` 响应。

```cpp
[[nodiscard]] bool respond_to_pending_client_writes(
        const scheduler::Event& event,
        NodeId server_id
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 提供调度器和场景上下文的事件。 |
| `server_id` | 发送响应的节点编号。 |

**返回值**：无响应需要发送或所需响应均已调度时返回 `true`；上下文无效或调度失败时返回 `false`。

### 事件

#### `ClientWriteEvent`

表示一次客户端写请求。

```cpp
ClientWriteEvent(
        scheduler::SimTime at,
        NodeId target_id,
        std::uint64_t request_id,
        std::string command,
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        const std::string& network_name,
        std::chrono::milliseconds election_timeout_min,
        std::chrono::milliseconds election_timeout_max,
        std::uint64_t seed,
        NodeId client_node = default_client_node,
        std::optional<std::uint64_t> redirected_term = std::nullopt
);
```

| 参数 | 说明 |
| --- | --- |
| `at` | 请求的虚拟投递时刻。 |
| `target_id` | 本次投递的目标节点。 |
| `request_id` | 客户端请求编号。 |
| `command` | 写入命令。 |
| `scheduler` | 事件处理期间使用的调度器。 |
| `nodes` | 事件处理期间使用的节点状态集合。 |
| `network_name` | 当前场景的网络名称。 |
| `election_timeout_min` | 选举超时下限。 |
| `election_timeout_max` | 选举超时上限。 |
| `seed` | 模拟使用的随机种子。 |
| `client_node` | 客户端挂靠节点。 |
| `redirected_term` | Leader 提示对应的任期。 |

#### `ClientWriteResponseEvent`

表示一次客户端写请求的响应。

```cpp
ClientWriteResponseEvent(
        scheduler::SimTime at,
        const scheduler::Event& context,
        NodeId server_id,
        NodeId client_node,
        std::uint64_t request_id,
        ClientWriteResult result,
        std::string retry_command = {}
);
```

| 参数 | 说明 |
| --- | --- |
| `at` | 响应的虚拟投递时刻。 |
| `context` | 提供调度器、节点集合和网络上下文的事件。 |
| `server_id` | 发送响应的节点。 |
| `client_node` | 接收响应的客户端挂靠节点。 |
| `request_id` | 对应的请求编号。 |
| `result` | 写请求的处理结果。 |
| `retry_command` | 可重试失败携带的原始命令。 |

### 类型

#### `ClientWriteResult`

| 结果 | 说明 |
| --- | --- |
| `ClientWriteSuccess` | 日志已经提交。 |
| `ClientWriteRedirect` | 提供 Leader 地址、任期和待重发的命令。 |
| `ClientWriteFailure::leader_unknown` | 目标节点不知道当前 Leader，可积压重试。 |
| `ClientWriteFailure::stale_redirect` | Leader 提示已不适用，可积压重试。 |
| `ClientWriteFailure::leadership_lost` | 原 Leader 无法确认提交结果，不自动重发。 |

[返回索引](#接口索引)
