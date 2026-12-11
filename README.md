# RaftSim：五节点 Raft 基线验证

RaftSim 是一个 C++20 实现的单进程离散事件模拟器。五个 Raft 节点通过虚拟时钟和事件队列收发 RPC，不使用真实网络或磁盘日志。基线验证覆盖 Leader 选举、心跳、日志复制和多数派提交，以及 Leader 崩溃和网络分区恢复。

## 在 Ubuntu 上复现

需要支持 C++20 的编译器、CMake 3.25 或更高版本、Ninja 和 nlohmann/json。以 Ubuntu 24.04 为例，可直接安装系统包，不需要 vcpkg：

```powershell
sudo apt update
```

```powershell
sudo apt install -y build-essential cmake ninja-build nlohmann-json3-dev
```

在仓库根目录配置、构建和测试：

```powershell
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
```

```powershell
cmake --build build --parallel
```

```powershell
ctest --test-dir build --output-on-failure
```

预期通过 **11 项测试**，包括直接运行可执行文件并核对退出码和报告内容的 CLI 端到端测试。基线代码版本 `c4dbcc6` 已在 Windows 和 Ubuntu 实机通过全部测试。

## 运行基线

保持当前目录为仓库根目录：

```powershell
./build/raftsim
```

程序默认读取当前目录下的 [`scenarios.json`](scenarios.json)，只运行以下三个场景。五节点配置使用固定种子 `42`，选举超时范围为 `150–300 ms`，三个场景各安排 100 条写入。

| 场景 | 验证内容 | 验收结果 |
| --- | --- | --- |
| `normal_writes` | 同构低延迟网络下持续写入 | 提交 100 条，安全性检查通过 |
| `leader_crash` | 当前 Leader 提交到第 10 条后崩溃 | 选出新 Leader，最终提交 100 条，安全性检查通过；记录实测重选时间 |
| `network_partition` | 从 `500 ms` 起按 `3–2` 分区，持续 `800 ms` 后恢复 | 最终提交 100 条，安全性检查通过，存活节点的已提交日志前缀一致 |

成功时终端显示 `Baseline: PASS (3/3)`，并在当前目录写入 `result.json`，覆盖同名文件。重选耗时按当次虚拟时间测量，不要求与其他工具链的结果完全相同。基线完成但检查失败时仍写出结果并返回非零；未观察到重选时以 `null` 表示没有测量值。

`invariants_passed` 表示独立校验器通过了同任期 Leader 唯一性、已提交前缀一致性和终态存活多数复制检查。`logs_consistent_after_heal` 只检查已提交前缀及提交位置，不要求未提交尾部相同。三场是否完成各自的预期写入还要看终端验收结果，不由 `invariants_passed` 单独表示。

## 命令行选项

```powershell
./build/raftsim --help
```

`-c` / `--config <path>` 指定配置路径；不指定场景时，配置必须包含全部三个基线场景。`--scenario <name>` 只运行指定场景，可与 `--config` 搭配，不创建或覆盖 `result.json`。

```powershell
./build/raftsim --scenario normal_writes
```

## 基线范围

本文只说明基础正确性验证。配置中的 `heterogeneous_writes` 不参与默认基线，异构网络诊断、改进机制与对照图表也不属于本版本的验收范围；当前报告的 `exploration` 部分尚无实验数据。模块接口见 [`docs/`](docs/)；配置字段见[配置文档](docs/config.md)。
