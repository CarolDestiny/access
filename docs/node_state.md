# NodeState API

头文件：[node_state.hpp](../include/node_state.hpp) · 实现：[node_state.cpp](../src/node_state.cpp) · 命名空间：`raftsim`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **类型** | [`NodeState`](#nodestate) | 封装单节点 Raft 状态 |
|  | [`NodeState::LogEntry`](#logentry) | 表示一条带任期的命令日志 |
| **日志** | [`append_log_entry`](#append_log_entry) | 追加日志项 |
|  | [`set_commit_index`](#set_commit_index) | 更新已提交位置 |
|  | [`set_last_applied`](#set_last_applied) | 更新已应用位置 |
| **复制进度** | [`initialize_replication_progress`](#initialize_replication_progress) | 初始化 Leader 的副本进度 |
|  | [`set_next_index`](#set_next_index) | 更新单节点的下次发送位置 |
|  | [`set_match_index`](#set_match_index) | 更新单节点的已确认位置 |
| **客户端写入** | [`pop_pending_client_write`](#pop_pending_client_write) | 移除最早等待应答的写入 |

## 调用约定

- 节点状态成员为私有；状态通过只读访问器读取，通过修改方法更新。
- 协议日志索引从 1 开始；`0` 表示空日志前缀。日志向量的第一个元素对应协议索引 1。
- `commit_index` 与 `last_applied` 初始为 0，并始终满足 `last_applied <= commit_index <= log.size()`。
- `next_index` 和 `match_index` 按节点编号索引，由 Leader 初始化和维护；初始化时各节点 `next_index = log.size() + 1`、`match_index = 0`。
- `LogEntry::command` 暂以字符串保存命令载荷；命令模型尚未定义。

## 接口详情

### 类型

#### `NodeState`

封装节点角色、任期、投票与选举计时器状态，以及日志与复制进度。默认构造的节点是 Follower，任期与所有进度从 0 开始。

```cpp
class NodeState {
public:
        struct LogEntry {
                std::uint64_t term;
                std::string command;
        };
};
```

只读状态访问器：`role()`、`current_term()`、`voted_for()`、`election_timer_generation()`、`votes_received()`、`log()`、`commit_index()`、`last_applied()`、`next_index()` 和 `match_index()`。

#### `LogEntry`

记录追加该命令时的任期及命令载荷。

### 日志

#### `append_log_entry`

在日志尾部追加一项。日志项位置即其 1-based 协议索引。

```cpp
[[nodiscard]] bool append_log_entry(LogEntry entry);
```

**返回值**：追加成功返回 `true`；日志长度无法表示为协议索引时返回 `false`。

#### `set_commit_index`

设置已提交日志的最高索引。该值只能前进，且不能超过本地日志长度。

```cpp
[[nodiscard]] bool set_commit_index(std::uint64_t index) noexcept;
```

#### `set_last_applied`

设置已应用到状态机的最高索引。该值只能前进，且不能超过 `commit_index`。

```cpp
[[nodiscard]] bool set_last_applied(std::uint64_t index) noexcept;
```

### 复制进度

#### `initialize_replication_progress`

按节点总数初始化 Leader 的复制进度向量。

```cpp
void initialize_replication_progress(std::size_t node_count);
```

#### `set_next_index`

更新指定节点下次发送的日志索引。有效范围为 `1` 到 `log.size() + 1`。

```cpp
[[nodiscard]] bool set_next_index(
        NodeId node,
        std::uint64_t index
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `node` | 副本节点编号。 |
| `index` | 下次发送的日志索引。 |

**返回值**：更新成功时返回 `true`；节点编号或索引无效时返回 `false`。

#### `set_match_index`

更新指定节点已确认保存的最高日志索引。该值只能前进且不能超过本地日志长度。

```cpp
[[nodiscard]] bool set_match_index(
        NodeId node,
        std::uint64_t index
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `node` | 副本节点编号。 |
| `index` | 已确认保存的日志索引。 |

**返回值**：更新成功时返回 `true`；节点编号或索引无效时返回 `false`。

### 客户端写入

#### `pop_pending_client_write`

移除最早等待应答的写入。

```cpp
[[nodiscard]] bool pop_pending_client_write() noexcept;
```

**返回值**：成功移除时返回 `true`；队列为空时返回 `false`，不改变节点状态。

[返回索引](#接口索引)
