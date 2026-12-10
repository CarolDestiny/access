# 模拟器 API

头文件：[simulator.hpp](../include/simulator.hpp) · 命名空间：`raftsim`

## 接口索引

| 分类 | 接口 | 功能 |
| --- | --- | --- |
| **模拟器** | [`init`](#init) | 初始化指定场景 |
|  | [`exec`](#exec) | 运行本场模拟的事件循环 |

## 调用约定

- 调用 [`init`](#init) 前，先通过 `raftsim::config::onload` 加载配置。
- 每个 `Simulator` 实例运行一场实验；需要运行多个场景时，为每个场景创建独立实例。
- `exec()` 在 stop 事件结束循环，或事件处理失败时返回。

## 接口详情

### 模拟器

#### `init`

按场景名称读取已加载配置，并初始化本场模拟。

```cpp
[[nodiscard]] bool init(
        std::string_view scenario_name
);
```

| 参数 | 说明 |
| --- | --- |
| `scenario_name` | 已加载配置中存在的场景名称。 |

**返回值**：场景配置可用且初始化成功时返回 `true`；配置未加载或场景不存在时返回 `false`。

#### `exec`

运行事件循环，直到遇到 stop 事件或事件处理失败。

```cpp
[[nodiscard]] bool exec();
```

**返回值**：处理 stop 事件并正常结束时返回 `true`；尚未成功初始化、事件队列在 stop 之前变空或事件处理失败时返回 `false`。

[返回索引](#接口索引)
