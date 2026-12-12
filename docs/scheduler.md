# 调度器 API

头文件：[scheduler.hpp](../include/scheduler.hpp) · 命名空间：`raftsim::scheduler`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **事件** | [`Event`](#event) | 可调度事件的基类 |
| **调度器** | [`schedule`](#schedule) | 将事件加入队列 |
|  | [`pop_next`](#pop_next) | 取出下一个事件 |
|  | [`now`](#now) | 查询当前虚拟时间 |
|  | [`network_random`](#network_random) | 获取本轮投递使用的随机引擎 |

## 调用约定

- 时间类型 `SimTime` 是 `std::chrono::milliseconds` 的别名。
- 派生事件通过 `EventPtr` 传给调度器。成功入队后，事件由调度器持有；成功取出后，所有权转移给调用方。
- 事件按发生时间从早到晚处理；同一时刻按入队顺序处理。
- 不接受早于当前虚拟时间的事件。
- 成功入队时为事件填写 `sequence`（入队编号）、`enqueued_at`（入队时的虚拟时间）和 `parent_sequence`（最近出队的事件编号，若有）。这些值用于事件追踪，不改变队列顺序。

## 接口详情

### 事件

#### `Event`

可调度事件的基类，具有不可变的虚拟发生时间和虚析构函数。具体事件通过继承扩展。

```cpp
struct Event {
        Event(
                EventId event_id,
                SimTime event_at
        ) noexcept;
        virtual ~Event() = default;

        const EventId id;
        const SimTime at;
};
```

| 参数 | 说明 |
| --- | --- |
| `event_id` | 供模拟器分发的事件编号。 |
| `event_at` | 事件计划发生的虚拟时刻。 |

[返回索引](#接口索引)

### 调度器

#### `schedule`

将派生事件加入调度队列。

```cpp
[[nodiscard]] bool Scheduler::schedule(
        EventPtr event
);
```

| 参数 | 说明 |
| --- | --- |
| `event` | 指向派生事件的独占指针，不能为空。 |

**返回值**：成功入队返回 `true`。指针为空、事件早于当前虚拟时间或序号耗尽时返回 `false`。调用按值接收独占指针，因此失败后事件对象由函数参数销毁。

#### `pop_next`

取出时间最早的事件，并推进虚拟时钟。

```cpp
[[nodiscard]] bool Scheduler::pop_next(
        EventPtr& out
) noexcept;
```

| 参数 | 说明 |
| --- | --- |
| `out` | 成功时接收事件的独占指针。 |

**返回值**：队列非空时取出一个事件并返回 `true`；队列为空时返回 `false`，不改变输出参数和虚拟时钟。

#### `now`

查询当前虚拟时间。

```cpp
[[nodiscard]] SimTime Scheduler::now() const noexcept;
```

**返回值**：当前虚拟时刻。初始值为零；成功取出事件后推进到该事件的发生时间。

#### `network_random`

获取随调度器实例保存的网络随机引擎。可通过 `Scheduler(std::uint64_t seed)` 指定种子；默认构造使用引擎的默认种子。队列排序不使用此引擎。

```cpp
[[nodiscard]] std::mt19937_64& Scheduler::network_random() noexcept;
```

**返回值**：本实例的随机引擎引用。

[返回索引](#接口索引)
