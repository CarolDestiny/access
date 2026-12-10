# 选举超时事件 API

头文件：[election_timeout_event.hpp](../include/election_timeout_event.hpp) · 命名空间：`raftsim::events`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **事件** | [`ElectionTimeoutEvent`](#electiontimeoutevent) | 表示某个节点的选举计时器到期 |
|  | [`ElectionTimeoutEvent` 构造函数](#构造函数) | 设置事件时间、节点和计时器代数 |

## 调用约定

- `ElectionTimeoutEvent` 继承 `scheduler::Event`，事件时间存放在基类的 `at` 中。
- `node` 使用公共类型 `raftsim::NodeId`。
- `generation` 用于标识该节点选举计时器的版本，可用于判定队列中的超时事件是否已过期。
- 事件对象可通过 `std::unique_ptr<scheduler::Event>` 交给调度器管理。

## 接口详情

### 事件

#### `ElectionTimeoutEvent`

表示指定节点在虚拟时刻 `at` 触发的选举超时。

```cpp
class ElectionTimeoutEvent final : public scheduler::Event {
public:
        ElectionTimeoutEvent(
                scheduler::SimTime at,
                NodeId node,
                std::uint64_t generation
        ) noexcept;

        const NodeId node;
        const std::uint64_t generation;
};
```

#### 构造函数

初始化基类事件时间以及本事件的节点编号和计时器代数。

| 参数 | 说明 |
| --- | --- |
| `at` | 选举超时发生的虚拟时刻。 |
| `node` | 发生超时的节点编号。 |
| `generation` | 该节点选举计时器的版本号。 |

**返回值**：无。

[返回索引](#接口索引)
