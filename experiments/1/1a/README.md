# 实验 1A：随机异构网络下的首次选举

## 结论

标准 Raft 可以自然选出到其他节点平均延迟较高的首任 Leader。异构组中 **263/1,000 场（26.3%）**的首任 Leader 平均基础 RTT 达到同拓扑最低值的 **1.5 倍或以上**。

## 做了什么实验

- **随机生成网络：** 用拓扑种子 `10001–10100` 生成 100 张五节点拓扑；每张图的 10 条双向链路独立均匀抽取 `3–120 ms` 的单向基础延迟，双向取值相同，保留 `±2 ms` 的消息抖动。
- **配对运行：** 每张拓扑使用 10 个 Raft 种子（全批依次为 `1–1000`），每个种子各跑一次异构和同构场景，共 2,000 场。不指定 Leader、不筛选拓扑，无故障；选举超时 `150–300 ms`，心跳间隔 `50 ms`，每 `10 ms` 写入一条、共 100 条，仿真截止时间 `10,000 ms`。
- **统计首任 Leader：** 从首条当选事件读取节点、任期和时间，将该节点到其余四节点的平均基础 RTT 除以同拓扑最低值，统计比值达到 `1.5` 的场次。写入未完成但首次选举记录完整的场次也计入。

## 复现方法

先按[项目说明](../../../README.md)编译模拟器，再从仓库根目录生成配置并运行。两次命令所用的输出目录应尚不存在。

```powershell
python -I experiments/1/1a/prepare.py build/exp1a
```

```powershell
python -I experiments/1/1a/run.py build/raftsim.exe build/exp1a build/exp1a-results --jobs 4
```

Linux 用 `python3` 和 `./build/raftsim`。生成目录保存配置及双种子清单；结果目录保存 `summary.json`、`runs.csv` 和 `logs/`。

### 原始运行：`1a-run-001`

[拓扑与双种子清单](results/1a-run-001/manifest.jsonl) · [逐场结果](results/1a-run-001/runs.csv) · [汇总](results/1a-run-001/summary.json) · [当选日志摘录](results/1a-run-001/election-excerpt.md)

- 本地归档为 `archives/1a-run-001.zip`，含 1,000 份实际配置、2,000 份事件日志以及场景与脚本快照；[SHA-256](results/1a-run-001/archive.sha256) 可用于校验。CSV 的 `log` 字段对应 ZIP 内路径，`config` 对应 ZIP 的 `configs/` 下的文件名。
- 模拟器源码提交：`bd0033606e4b8d2d22206da6d3bd7c1ed35f85a7`。环境：Windows 11（26300）、MinGW-w64 GCC 16.2.0 / libstdc++、CMake 4.4.2、Ninja Debug、Python 3.14.7。原批次用 `--jobs 6`，输入目录为 `build/exp1a-ieh2k6om/configs`，输出目录为 `build/exp1a-ieh2k6om/full`。
- 归档中的原始脚本 SHA-256：`prepare.py` 为 `7142a68886c1adc739898aa03192f3aee1bb5d7dc65a3238f86f6387d545c0db`，`run.py` 为 `54aeb4fa0b323245031d3b9ac0551ca787d2f8cc7d652fc3280d3d569f8d943c`；可执行文件指纹见汇总。
