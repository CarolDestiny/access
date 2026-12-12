# 实验 2：Raft Leader 的事件处理负担

**研究问题：** 在一个五节点 Raft 组中，大部分消息都要经由 Leader 处理，这是否会成为整个集群的性能瓶颈？

- [实验 2A](2a/README.md)：持续写入下，Leader 每 100 ms 处理的有效事件数平均为单个 Follower 的 4.25 倍。
- [实验 2B](2b/README.md)：每节点限额 2 Event/ms 时，仅提高 Leader 的处理额度就使截止完成率从 84.61% 恢复至 100%，说明 Leader 在该模型下构成瓶颈。
- [实验 2C](2c/README.md)：五节点同构网络中，G4J 在不限额时保持原有事件量与提交延迟，在 1～3 Event/ms 下将提交速率恢复到输入速率 100 条/秒。

## 封版归档

封版标签：`experiment-2`。2A、2B 基准保留在 `aa64394`，2C 冻结 G4J 的实现与参数。三个原始 ZIP 分别保存在本地，不合并、不提交 Git。源码、测试、脚本、结果表及校验值随标签保存。

| 批次 | 本地 ZIP | 校验文件 |
| --- | --- | --- |
| 2A | `2a/archives/2a-run-001.zip` | [SHA-256](2a/results/2a-run-001/archive.sha256) |
| 2B | `2b/archives/2b-run-001.zip` | [SHA-256](2b/results/2b-run-001/archive.sha256) |
| 2C | `2c/archives/2c-run-001.zip` | [SHA-256](2c/results/2c-run-001/archive.sha256) |

## 复现完整对照

在封版源码的仓库根目录按[构建说明](../../README.md)编译。以下命令需要 Python 3 和两个尚不存在的输出目录，不依赖原始 ZIP。Linux 使用 `python3` 和实际构建出的 `raftsim` 路径。

```powershell
python -I experiments/2/2c/run.py ./build/raftsim.exe build/replay-2c --workers 10
```

```powershell
python -I experiments/2/2c/verify.py build/replay-2c build/replay-2c-results
```

上述流程按 2A、2B 口径分别运行 G0 和 G4J，共 680 场。持有原始基准 ZIP 时可在第二条命令末尾加 `--frozen` 核对 G0 的日志和表格。此前的 625 场[机制对照](2c/results/2c-run-001/ablation.csv)单独保存，不计入正式复跑。
