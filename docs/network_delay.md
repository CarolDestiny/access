# 网络投递延迟 API

头文件：[network_delay.hpp](../include/network_delay.hpp) · 命名空间：`raftsim::network_delay`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **延迟计算** | [`delivery_delay`](#delivery_delay) | 计算单条消息的投递延迟 |

## 接口详情

### 延迟计算

#### `delivery_delay`

按链路方向计算实际投递延迟。跨节点延迟为基础延迟加上均匀采样的整数毫秒偏移，偏移范围为 `[-jitter_ms, +jitter_ms]`，结果限制在 `0` 到 `std::chrono::milliseconds::max()` 之间。同节点延迟为 `0`。同节点投递和零抖动配置均不消耗随机数。

```cpp
[[nodiscard]] bool delivery_delay(
        std::string_view network,
        NodeId from,
        NodeId to,
        std::mt19937_64& random,
        std::chrono::milliseconds& out
);
```

| 参数 | 说明 |
| --- | --- |
| `network` | 已加载的网络配置名称。 |
| `from` | 发送节点 ID。 |
| `to` | 接收节点 ID。 |
| `random` | 调用方持有的随机引擎。 |
| `out` | 成功时接收本次投递延迟。 |

**返回值**：成功时返回 `true`。配置未加载、网络不存在或节点 ID 无效时返回 `false`，不改变 `out` 或随机引擎。

[返回索引](#接口索引)
