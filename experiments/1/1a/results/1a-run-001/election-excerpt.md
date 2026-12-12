# 高平均 RTT 节点自然当选：拓扑 10065，Raft 种子 647

复现配置：`configs/t10065-r647.json`。原始事件日志：`logs/t10065-r647-heterogeneous_writes.log`。路径均相对于 `1a-run-001.zip`。

单向基础延迟矩阵（ms，按 N0～N4 排列；链路抖动 ±2 ms）：

```text
  0  112   80   32    5
112    0  110   23   10
 80  110    0    4   21
 32   23    4    0   11
  5   10   21   11    0
```

原始日志第 240～245 行：

```text
[00000254 ms]
  process 31 | event #114 RequestVoteResponse candidate=1 voter=3 term=1 granted=true (scheduled=254ms, enqueued=229ms, queue_delay=25ms, parent=#109)
    elected Leader: quorum reached
    state node=1 role=Candidate->Leader term=1->1 log_size=0->0 commit_index=0->0
    enqueue #115 HeartbeatTimeout leader=1 term=1 scheduled=254ms enqueued=254ms parent=#114
    result=processed
```

N1 的平均基础 RTT 是 127.5 ms，同图最低值是 N4 的 23.5 ms（比值约 5.43）。N1 的多数派基础 RTT 是 46 ms，同图最低值为 20 ms（比值 2.3）。该场仍完成了 100 条写入。摘录仅用于说明一次自然当选过程，不单独作为出现频率或实际提交代价的证据。
