# 客户端写事件 API

头文件：[client_write_event.hpp](../include/client_write_event.hpp) · 实现：[client_write_event.cpp](../src/client_write_event.cpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **发送** | [`send_client_write`](#send_client_write) | 向指定节点安排一条客户端写请求 |
| **处理** | [`handle_client_write`](#handle_client_write) | 将写命令追加到 Leader 日志 |
| **事件** | [`ClientWriteEvent`](#clientwriteevent) | 携带写请求目标与命令 |

## 调用约定

- 每条客户端写请求是一个独立事件；事件拥有命令字符串，不引用调用方的临时数据。
- `send_client_write` 按调用者给定的 Leader 节点编号安排当前虚拟时刻的请求；处理时若该节点不是 Leader，请求被忽略。
- `handle_client_write` 只接收基类 `scheduler::Event`，并验证事件编号及派生类型。
- 当前处理只将 `{Leader 当前任期, 命令}` 追加到 Leader 本地日志；不会发送 AppendEntries、复制到 Follower 或提交日志。
- `request_id` 用于标识该客户端请求，当前不执行去重。

## 接口详情

### 发送

#### `send_client_write`

校验节点编号和命令后，向调度器安排一条客户端写事件。

```cpp
[[nodiscard]] bool send_client_write(
        scheduler::Scheduler& scheduler,
        std::vector<NodeState>& nodes,
        NodeId leader_id,
        std::uint64_t request_id,
        std::string command
);
```

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收新事件的调度器。 |
| `nodes` | 模拟中的节点状态集合，必须在事件处理期间保持有效。 |
| `leader_id` | 本次请求目标节点编号。 |
| `request_id` | 客户端写请求的唯一编号。 |
| `command` | 要追加到 Leader 日志的命令载荷，不能为空。 |

**返回值**：事件成功加入调度器时返回 `true`；节点编号无效、命令为空或调度失败时返回 `false`。

### 处理

#### `handle_client_write`

处理客户端写请求；目标节点为 Leader 时，将命令以当前任期追加到其本地日志。

```cpp
[[nodiscard]] bool handle_client_write(
        const scheduler::Event& event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 客户端写请求的基类引用。 |

**返回值**：请求成功处理或目标节点不是 Leader 时返回 `true`；事件类型、节点编号无效或日志追加失败时返回 `false`。

### 事件

#### `ClientWriteEvent`

```cpp
class ClientWriteEvent final : public scheduler::Event {
public:
        const NodeId leader_id;
        const std::uint64_t request_id;
        const std::string command;
};
```

事件基类保存调度器和节点集合的指针；这些对象必须比排队中的事件存活更久。

[返回索引](#接口索引)
