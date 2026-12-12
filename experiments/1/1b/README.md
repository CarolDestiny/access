# 实验 1B：慢链路对依赖副本的请求有何影响

## 结论

接入 Follower 与 Leader 之间的单向基础延迟从 **5 ms 增至 50 ms** 后，等待接入 Follower 本地提交的请求耗时 P50 从 **20 ms 增至 110 ms（5.5 倍）**，P95 从 **24 ms 增至 118 ms**。Leader 追加到多数派提交的 P50 仍为 **9 ms**。每场等本地提交的任务峰值由 **3–4 个增至 12–13 个**。

| 阶段（ms） | 5 ms 链路 P50 / P95 | 50 ms 链路 P50 / P95 | 同种子同请求增量 P50 / P95 |
| --- | ---: | ---: | ---: |
| Follower 接入 → Leader 追加 | 5 / 7 | 50 / 52 | +45 / +48 |
| Leader 追加 → 多数派提交 | 9 / 10 | 9 / 11 | 0 / +3 |
| 多数派提交 → Follower 本地提交 | 6 / 10 | 51 / 57 | +45 / +51 |
| Follower 接入 → 多数派提交 | 14 / 16 | 59 / 62 | +45 / +49 |
| Follower 接入 → Follower 本地提交 | 20 / 24 | 110 / 118 | +90 / +99 |

## 做了什么实验

用 20 个种子（`1–20`），每个种子各跑快、慢两组，共 40 场。固定 N0 为客户端挂靠及接入 Follower，N1 的首轮超时设为 200 ms、其余节点设为 500 ms，N1 仍须通过正常多数派投票当选；后续超时使用原规则。只有 N0↔N1 的单向基础延迟改变，其余链路始终为 5 ms，全部链路保留 ±2 ms 抖动。每场从 1010 ms 起每 10 ms 向 N0 发一笔写入，共 100 笔；N0 返回本地重定向，客户端重发给 N1。40 场均由 N1 当选且没有换届，4,000 笔写入全部提交并通过校验。

从同一份日志计算「等 Leader 提交」和「等 N0 本地提交」两种释放条件。N0 的本地提交索引覆盖对应日志时，视为依赖任务可开始；未模拟真正的业务执行或状态机应用。等待量是已接入但未达到释放条件的任务数，不是事件队列长度。分位数用最近秩法；增量先按种子与请求配对作差，再取分位数。

## 复现方法

从仓库根目录运行。需要 Python 3.8+、CMake、Ninja、C++20 编译器和 `nlohmann_json`。脚本在新输出目录复制源码并构建实验版，只调整首轮超时和工作负载接入方式，不修改工作区的标准模拟器源码。

```powershell
python -I experiments/1/1b/run.py build/exp1b-repeat
```

Linux 使用 `python3`。若 CMake 不能自动找到依赖，可用 `--cmake-option=-Dnlohmann_json_DIR=<包配置目录>`。本轮在 Windows、GCC 16.2.0 下基于 `9f361cc` 运行，使用 `--cmake-option=-DCMAKE_BUILD_TYPE=Debug`。输出目录包含配置、日志和统计 CSV/JSON。

### 原始运行：`1b-run-001`

[汇总](results/1b-run-001/summary.json) · [逐场统计](results/1b-run-001/runs.csv) · [逐笔时间点](results/1b-run-001/writes.csv) · [归档 SHA-256](results/1b-run-001/archive.sha256)

本地 ZIP 位于 `archives/1b-run-001.zip`，由 Git 忽略。它保存了 40 份实际配置、40 份原始日志、统计结果、实验构建源码、运行脚本和本轮使用的 Windows 可执行文件。归档内的 `provenance/sha256.json` 记录逐文件校验值。

CSV 中 `seed` 和 `link_ms` 对应归档内 `configs/s<seed>-d<link_ms>.json` 与 `logs/s<seed>-d<link_ms>.log`。复跑使用新目录，不覆盖本轮。
