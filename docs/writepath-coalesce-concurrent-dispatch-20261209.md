# Scalar whole-file coalescing: concurrent distinct-parent dispatch（2026-12-09）

本记录修复 25 µs `auto` coalescer 在恢复/批量调度上的两个退化：

1. 旧 `run()` 在一个窗口内串行执行每个 `(parent, generation)` 组。多个父目录同时写入时，
   第一组的 prepare/upload/publish 完整 RPC 会阻塞其余组，32 个独立父目录可退化成 32 次
   单发 scalar 调用。
2. 直接把所有组改成无约束并发又会让同一父目录的批次提前返回，下一窗口的到达流变稀，
   批次从 K=8 碎成 K=1–3。受控 fixture 上 8 writer 216.7→174.5 files/s、32 writer
   213.3→206.3，proposals/file 从 0.42/0.45 升到 0.84/1.02，因此该版本未采用。

最终实现（`fs/cluster/files/whole_file_coalescer.go`）：

- 每个 `(parent, generation)` 有一把引用计数 key gate；同 key 的组严格串行，避免提前返回
  打散后续批次。
- 不同 key 的组在窗口内并发 prepare/upload/publish，并发度由 `dispatchSem` 限制为
  `maxItems`；等待 gate 的组不占 semaphore。
- 每次窗口提交后等待本窗口的 dispatch 完成，再收集下一窗口。该等待是批处理边界，不是
  全局一致性锁：它只属于一个 Client 的 coalescer，替代旧实现中“阻塞在单个 RPC 内”的
  隐式背压。
- 队列仍有界（`maxItems*4`）；ctx 取消会唤醒 gate/semaphore 等待并逐项返回 unknown，
  已提交组在 `done` 关闭前全部 drain。没有 server 方法、wire、capability、卷格式、
  Lease/Fencing/CAS、RF3、Sync 或 `durable_closed` 变化。

## 1. 真实 fixture A/B

同一台主机、disk4 隔离根、真实三 voter Authority + 三个 `backend.Local` RF3 Data，
`BenchmarkDirectWholeFileConcurrentWriteLanes/writers={1,8,32}-files=1`，
`-benchtime=64x -count=1`，`CPFS_WHOLEFILE_BENCH_COALESCE=1`、窗口 25 µs、max 8。
baseline 是 detached worktree `d802e93b`，new 是本次工作树；两边使用各自 fresh fixture。

| writers | lane | files/s | proposals/file | meta-commits/file | p50 ms/file | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | new off | 69.26 | 3.016 | 2.000 | 14.30 | 19.64 |
| 1 | new on | 69.14 | 3.016 | 2.000 | 14.11 | 21.43 |
| 8 | baseline on | 216.7 | 0.4219 | 0.2852 | 4.61 | 63.59 |
| 8 | new on | 217.1 | 0.4043 | 0.2734 | 4.61 | 61.65 |
| 32 | baseline on | 213.3 | 0.4482 | 0.3252 | 4.69 | 190.89 |
| 32 | new on | 225.9 | 0.3999 | 0.2646 | 4.43 | 216.12 |

32-writer 追加 `-count=3`（每次仍是 fresh fixture，取三次中位数）：

| lane | files/s | proposals/file | meta-commits/file | p50 ms/file | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline on | 214.3 | 0.4570 | 0.3350 | 149.44 | 188.71 |
| new on | 239.0 | 0.3965 | 0.2646 | 140.27 | 211.31 |

结论只到同宿主、fixture 诊断：8 writer 单次中性（216.7→217.1）；32 writer
三次中位数 214.3→239.0（+11.5%），proposals 0.4570→0.3965、meta-commits
0.3350→0.2646；32 writer p99 188.7→211.3 ms 变差，不宣称尾延迟改善。
单 writer 与 off 差 0.2%，在噪声内。该数据不是产品多进程、跨机、掉电或正式性能资格。

## 2. 回归测试

新增 `TestWholeFileCoalescerDispatchesDistinctParentsConcurrently`：两个真实父目录、
各 2 个 K=2 调用，在 publish hook 中等待两组同时进入。旧串行 dispatch 会在第一组阻塞，
测试失败；新实现两组重叠并全部 `durable_closed`。原有 7 个 coalescer 测试继续覆盖
分组、lone scalar、重复名隔离、取消、unknown ACK 不重放、partial prepare fail-closed
和 capability 拒绝。

## 3. 边界

- 仍只影响 SDK/Afero 的 `CreateDataWriteClose` 并发形态；FUSE 分块 `WriteAt` 不变。
- 不同 `Client`/进程之间不聚合；32-parent 产品矩阵、10k/100k、跨机、掉电、24h 和正式
  性能仍 OPEN。
- 该优化不改变任何确认边界：每个文件仍有自己的 create+lease、prepare、RF3 三副本、
  publish/CAS、native Apply/Sync 与最终 `durable_closed`。

