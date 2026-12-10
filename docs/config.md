# 配置 API

头文件：[config.hpp](../include/config.hpp) · 命名空间：`raftsim::config`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **加载与卸载** | [`onload`](#onload) | 加载配置 |
|  | [`unload`](#unload) | 卸载配置 |
| **集群** | [`get_node_count`](#get_node_count) | 查询节点数 |
|  | [`get_seed`](#get_seed) | 查询随机种子 |
|  | [`get_election_timeout_range`](#get_election_timeout_range) | 查询选举超时范围 |
|  | [`get_heartbeat_interval`](#get_heartbeat_interval) | 查询心跳间隔 |
| **网络** | [`base_delay`](#base_delay) | 查询单向基础延迟 |
|  | [`get_jitter`](#get_jitter) | 查询抖动幅度 |
| **场景** | [`get_scenario_count`](#get_scenario_count) | 查询场景数 |
|  | [`get_scenario_name`](#get_scenario_name) | 按索引查询场景名 |
|  | [`get_scenario_network`](#get_scenario_network) | 查询场景使用的网络 |
|  | [`get_workload_writes`](#get_workload_writes) | 查询写请求数量 |
|  | [`get_workload_interval`](#get_workload_interval) | 查询写请求生成间隔 |
|  | [`get_max_time`](#get_max_time) | 查询场景时间上限 |
| **故障** | [`get_fault_count`](#get_fault_count) | 查询故障数 |
|  | [`get_fault_type`](#get_fault_type) | 查询故障类型 |
|  | [`get_fault_at`](#get_fault_at) | 查询定时触发时刻 |
|  | [`get_fault_after_committed_writes`](#get_fault_after_committed_writes) | 查询提交数触发阈值 |
|  | [`get_fault_node`](#get_fault_node) | 查询崩溃节点 |
|  | [`get_fault_groups`](#get_fault_groups) | 查询分区分组 |
|  | [`get_fault_duration`](#get_fault_duration) | 查询分区时长 |

## 调用约定

先调用 [`onload`](#onload) 加载 JSON，成功后再查询；不再使用时调用 [`unload`](#unload)。

- 查询成功返回 `true` 并写入出参；返回 `false` 时出参保持不变。未加载配置时，所有查询均返回 `false`。
- 节点编号、场景索引和故障索引均从 `0` 开始。场景按名称排序，故障按 JSON 数组顺序排列。
- 查询得到的 `std::string_view` 和 `std::span` 在下一次成功加载或卸载后失效。
- 时间、时长和网络延迟均使用虚拟毫秒。

## 接口详情

### 加载与卸载

#### `onload`

加载配置。

```cpp
[[nodiscard]] bool onload(
        Set set
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `set` | 将 `set.path` 设为要加载的 JSON 文件路径。 |

**返回值**：成功返回 `true`；文件无法读取或配置无效时返回 `false`，已加载的配置保持不变。

#### `unload`

卸载配置。

```cpp
[[nodiscard]] bool unload() noexcept;
```

**返回值**：返回 `true`。未加载时也可以调用。

[返回索引](#接口索引)

### 集群

#### `get_node_count`

查询节点数。

```cpp
[[nodiscard]] bool get_node_count(
        int& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `out` | 输出节点总数。 |

#### `get_seed`

查询随机种子。

```cpp
[[nodiscard]] bool get_seed(
        std::uint64_t& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `out` | 输出配置中的随机种子。 |

#### `get_election_timeout_range`

查询选举超时范围。

```cpp
[[nodiscard]] bool get_election_timeout_range(
        std::chrono::milliseconds& min_out,
        std::chrono::milliseconds& max_out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `min_out` | 输出选举超时下限。 |
| `max_out` | 输出选举超时上限。 |

#### `get_heartbeat_interval`

查询心跳间隔。

```cpp
[[nodiscard]] bool get_heartbeat_interval(
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `out` | 输出 Leader 发送心跳的间隔。 |

[返回索引](#接口索引)

### 网络

#### `base_delay`

查询单向基础延迟。

```cpp
[[nodiscard]] bool base_delay(
        std::string_view network,
        NodeId from,
        NodeId to,
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `network` | 网络名称。 |
| `from` | 发送节点编号。 |
| `to` | 接收节点编号。 |
| `out` | 输出不含抖动的单向基础延迟。 |

**返回值**：网络不存在或任一节点编号越界时返回 `false`。

#### `get_jitter`

查询抖动幅度。

```cpp
[[nodiscard]] bool get_jitter(
        std::string_view network,
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `network` | 网络名称。 |
| `out` | 输出抖动的最大偏移幅度，不是某条消息的实际偏移。 |

**返回值**：网络不存在时返回 `false`。

[返回索引](#接口索引)

### 场景

按名称查询时，场景不存在则返回 `false`。

#### `get_scenario_count`

查询场景数。

```cpp
[[nodiscard]] bool get_scenario_count(
        std::size_t& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `out` | 输出场景总数。 |

#### `get_scenario_name`

按索引查询场景名。

```cpp
[[nodiscard]] bool get_scenario_name(
        std::size_t index,
        std::string_view& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `index` | 场景在名称排序后的索引。 |
| `out` | 输出场景名称。 |

**返回值**：索引越界时返回 `false`。

#### `get_scenario_network`

查询场景使用的网络。

```cpp
[[nodiscard]] bool get_scenario_network(
        std::string_view scenario,
        std::string_view& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `out` | 输出该场景引用的网络名称，可传给网络查询接口。 |

#### `get_workload_writes`

查询写请求数量。

```cpp
[[nodiscard]] bool get_workload_writes(
        std::string_view scenario,
        std::uint64_t& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `out` | 输出计划生成的不同写请求总数，不是实际提交数。 |

#### `get_workload_interval`

查询写请求生成间隔。

```cpp
[[nodiscard]] bool get_workload_interval(
        std::string_view scenario,
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `out` | 输出相邻两个新写请求的生成间隔。 |

#### `get_max_time`

查询场景时间上限。

```cpp
[[nodiscard]] bool get_max_time(
        std::string_view scenario,
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `out` | 输出从场景开始计算的虚拟时间上限。 |

[返回索引](#接口索引)

### 故障

场景不存在、故障索引越界或所查字段不适用于该故障时，查询返回 `false`。

#### `get_fault_count`

查询故障数。

```cpp
[[nodiscard]] bool get_fault_count(
        std::string_view scenario,
        std::size_t& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `out` | 输出故障总数。场景没有故障时，查询成功并输出 `0`。 |

#### `get_fault_type`

查询故障类型。

```cpp
[[nodiscard]] bool get_fault_type(
        std::string_view scenario,
        std::size_t index,
        FaultType& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `index` | 故障索引。 |
| `out` | 输出 `FaultType::crash_node`（指定节点崩溃）、`FaultType::crash_leader`（当前 Leader 崩溃）或 `FaultType::partition`（网络分区）。 |

#### `get_fault_at`

查询定时触发时刻。

```cpp
[[nodiscard]] bool get_fault_at(
        std::string_view scenario,
        std::size_t index,
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `index` | 故障索引。 |
| `out` | 输出 `at_ms`，即从场景开始算起的触发时刻，`0` 合法。 |

**返回值**：故障按提交数触发时返回 `false`。

#### `get_fault_after_committed_writes`

查询提交数触发阈值。

```cpp
[[nodiscard]] bool get_fault_after_committed_writes(
        std::string_view scenario,
        std::size_t index,
        std::uint64_t& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `index` | 故障索引。 |
| `out` | 输出触发故障前需提交的不同写请求数量。 |

**返回值**：故障按时刻触发时返回 `false`。

#### `get_fault_node`

查询崩溃节点。

```cpp
[[nodiscard]] bool get_fault_node(
        std::string_view scenario,
        std::size_t index,
        NodeId& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `index` | 故障索引。 |
| `out` | 输出指定崩溃节点的编号。 |

**返回值**：`FaultType::crash_node` 以外的故障返回 `false`。

#### `get_fault_groups`

查询分区分组。

```cpp
[[nodiscard]] bool get_fault_groups(
        std::string_view scenario,
        std::size_t index,
        std::span<const NodeId>& first,
        std::span<const NodeId>& second
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `index` | 故障索引。 |
| `first` | 输出第一组节点编号的只读视图。 |
| `second` | 输出第二组节点编号的只读视图。 |

**返回值**：`FaultType::partition` 以外的故障返回 `false`。

#### `get_fault_duration`

查询分区时长。

```cpp
[[nodiscard]] bool get_fault_duration(
        std::string_view scenario,
        std::size_t index,
        std::chrono::milliseconds& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `scenario` | 场景名称。 |
| `index` | 故障索引。 |
| `out` | 输出从分区触发到链路恢复的持续时间。 |

**返回值**：`FaultType::partition` 以外的故障返回 `false`。

[返回索引](#接口索引)
