# 客户端写事件 API

头文件 [client_write_event.hpp](../include/client_write_event.hpp) · 实现 [client_write_event.cpp](../src/client_write_event.cpp) · 命名空间 `raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| 发送 | [`send_client_write`](#send_client_write) | 向指定节点安排写请求 |
| 处理 | [`handle_client_write`](#handle_client_write) | 处理服务端收到的请求 |
| 处理 | [`handle_client_write_response`](#handle_client_write_response) | 处理客户端收到的响应 |
| 处理 | [`respond_to_pending_client_writes`](#respond_to_pending_client_writes) | 发送已提交请求或 Leader 退位时的响应 |
| 事件 | [`ClientWriteEvent`](#clientwriteevent) | 携带请求目标和命令 |
| 事件 | [`ClientWriteResponseEvent`](#clientwriteresponseevent) | 携带写请求的处理结果 |

## 调用约定

- 客户端默认挂靠节点 `0`。同节点传输耗时 `0 ms`，跨节点请求和响应分别使用拓扑矩阵中对应方向的延迟。
- 客户端写入成功表示对应日志已经提交。`request_id` 用于关联请求与响应，重定向时保持不变。
- 模拟客户端将携带原命令的 `leader_unknown` 和 `stale_redirect` 响应加入积压队列，等待有效心跳后重发。收到 `leadership_lost` 时结束本次请求，原 Leader 无法确认提交结果，该日志仍可能由后续 Leader 提交。

## 发送

### `send_client_write`

将写入安排到目标节点。返回值表示是否成功调度。

| 参数 | 说明 |
| --- | --- |
| `scheduler` | 接收事件的调度器。 |
| `nodes` | 模拟的节点状态集合。 |
| `network_name` | 当前场景的网络名称。 |
| `election_timeout_min` | 选举超时下限。 |
| `election_timeout_max` | 选举超时上限。 |
| `seed` | 模拟使用的随机种子。 |
| `target_id` | 请求目标节点编号。 |
| `request_id` | 客户端请求编号。 |
| `command` | 写入命令，不能为空。 |
| `client_node` | 客户端挂靠节点编号，默认为 `0`。 |
| `redirected_term` | 重定向提示所属任期，首次投递时为空。 |

## 处理

### `handle_client_write`

Leader 追加日志并发起复制。其他节点依据当前任期获知的 Leader 地址，返回重定向或失败响应。返回值表示事件处理是否成功。

| 参数 | 说明 |
| --- | --- |
| `event` | 客户端写请求的基类引用。 |

### `handle_client_write_response`

收到重定向时，保留同一请求编号和命令并重新投递。Simulator 根据失败原因决定是否将请求加入积压队列。返回值表示事件处理是否成功。

| 参数 | 说明 |
| --- | --- |
| `event` | 客户端写响应的基类引用。 |

### `respond_to_pending_client_writes`

给已提交的请求发送成功响应。节点退位时，为其无法确认已提交的请求发送 `leadership_lost`。返回值表示响应是否成功调度。

| 参数 | 说明 |
| --- | --- |
| `event` | 提供调度器和场景上下文的事件。 |
| `server_id` | 发送响应的服务端节点。 |

## 事件

### `ClientWriteEvent`

| 字段 | 说明 |
| --- | --- |
| `target_id` | 本次投递的节点编号。 |
| `request_id` | 客户端请求编号。 |
| `command` | 写入命令。 |
| `client_node` | 客户端挂靠节点编号。 |
| `redirected_term` | 重定向提示所属任期。 |

### `ClientWriteResponseEvent`

| 字段 | 说明 |
| --- | --- |
| `server_id` | 回复来自哪个节点。 |
| `client_node` | 接收响应的客户端挂靠节点。 |
| `request_id` | 对应的请求编号。 |
| `result` | 成功、重定向或失败结果。 |
| `retry_command` | 可重试失败携带的原始命令。 |

| 结果 | 说明 |
| --- | --- |
| `ClientWriteSuccess` | 日志已经提交。 |
| `ClientWriteRedirect` | 包含 Leader 地址、任期和待重发命令。 |
| `ClientWriteFailure::leader_unknown` | 目标节点尚不知道当前 Leader。 |
| `ClientWriteFailure::stale_redirect` | 目标节点的状态已无法满足重定向提示。 |
| `ClientWriteFailure::leadership_lost` | 原 Leader 退位，无法确认提交结果。 |

事件基类保存调度器、节点集合和网络名称的指针，这些对象必须比排队中的事件存活更久。

[返回索引](#接口索引)
