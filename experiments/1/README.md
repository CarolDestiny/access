# 实验 1：Leader 的网络位置与 Raft 性能

**研究问题：** 标准 Raft 的选举机制是否会选出到其他节点延迟较高的 Leader？这种延迟对集群整体性能有什么影响？能否通过改进选举策略降低写入提交延迟？

- [实验 1A](1a/README.md)：标准 Raft 可以自然选出到其他节点平均延迟较高的首任 Leader。
- [实验 1B](1b/README.md)：慢链路会延长接入副本本地提交的耗时，即使多数派提交耗时基本不变。会导致依赖任务等待时间大幅延长。
- [实验 1C](1c/README.md)：固定写入速率下，慢链路使更多依赖本地提交的任务同时等待，会积压消息。会导致内存占用提升或者触发拒绝请求。
- [实验 1D](1d/README.md)：引入 RTT RMS 打分，参与 Leader 选择，崩溃组多数配对重选更快，依赖任务等待和积压下降。

## 封版归档

封版标签：`experiment-1`。模拟器和实验数据冻结于 `156bdc2`；标签另包含本页的归档索引和复现指令。原始 ZIP 分批保存在各子实验的 `archives/` 目录，不合并打包、不提交到 Git。源码、脚本、统计结果和下列校验值随标签保存。

| 批次 | 本地 ZIP | 校验文件 |
| --- | --- | --- |
| 1A | `1a/archives/1a-run-001.zip` | [SHA-256](1a/results/1a-run-001/archive.sha256) |
| 1B | `1b/archives/1b-run-001.zip` | [SHA-256](1b/results/1b-run-001/archive.sha256) |
| 1C | `1c/archives/1c-run-001.zip` | [SHA-256](1c/results/1c-run-001/archive.sha256) |
| 1D 第一版 | `1d/archives/1d-run-001.zip` | [SHA-256](1d/results/1d-run-001/archive.sha256) |
| 1D RMS 版 | `1d/archives/1d-run-002.zip` | [SHA-256](1d/results/1d-run-002/archive.sha256) |
| 1D 正式版（含依赖任务分析） | `1d/archives/1d-run-003.zip` | [SHA-256](1d/results/1d-run-003/archive.sha256) |

## 在 Ubuntu 上复现

以下命令在 Ubuntu 24.04 或兼容环境、仓库根目录执行。使用独立的构建和输出目录；重跑时更换实验输出目录名，不覆盖前一次结果。完整批次会生成数 GiB 日志，请预留磁盘空间。

```bash
sudo apt update
sudo apt install -y build-essential cmake ninja-build nlohmann-json3-dev python3

git fetch origin tag experiment-1
git switch --detach experiment-1

cmake -S . -B build-linux -G Ninja -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON
cmake --build build-linux --parallel 4
ctest --test-dir build-linux --output-on-failure
```

```bash
# 1A：生成随机拓扑并运行异构、同构对照
python3 -I experiments/1/1a/prepare.py build-linux/exp1a-input
python3 -I experiments/1/1a/run.py ./build-linux/raftsim build-linux/exp1a-input build-linux/exp1a --jobs 4

# 1B：脚本在输出目录内单独构建固定接入路径的实验版
python3 -I experiments/1/1b/run.py build-linux/exp1b --cmake-option=-DCMAKE_BUILD_TYPE=Debug

# 1C：基于这次 1B 的逐笔记录复算等待积压
python3 -I experiments/1/1c/run.py build-linux/exp1c --input build-linux/exp1b/writes.csv

# 1D：复跑当前三组对照，再重放同一批日志上的依赖任务
python3 -I experiments/1/1d/run.py ./build-linux/raftsim build-linux/exp1d
python3 -I experiments/1/1d/analyze_dependencies.py build-linux/exp1d build-linux/exp1d-dependencies
```

1D 复用仓库内封版的 1A 拓扑清单，不依赖本次 1A 的输出。若只想对封版数据复算 1C，去掉 `--input` 即可使用 Git 内已归档的 1B 逐笔记录。原始批次在 Windows 运行；Linux 复跑验证实验流程，编译器和标准库差异可能导致相同种子的轨迹及统计值不同，不以逐字节匹配为验收条件。
