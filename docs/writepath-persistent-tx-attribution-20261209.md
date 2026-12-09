# 整文件写路径的 placement / Authority / Raft 事务归因（2026-12-09）

> **2026-12-09 更正**：本文 K=8 的 `placement-tx/file≈1.004` 来自基准 fixture
> 没有注册生产一直注册的 `RegisterNativeBatch("placement", ...)`，不是产品
> 稳态成本。修正 fixture 后同一 1-slot 几何的 K=8 为
> `authority-tx/file≈1.06`、`placement-tx/file≈0.16`、`raft-tx/file≈0.81`。
> 生产 64-slot 几何下真正的 per-file placement 事务是冷启动 volume
> allocation；修复与配对 A/B 见
> [writepath-placement-prepare-prime-20261209.md](writepath-placement-prepare-prime-20261209.md)。
> 下文保留原始错误归因与测量过程，不应再作为 K=8 产品 placement 成本的依据。

本文闭合一个只读诊断缺口：现有整文件 A/B 只报告 leader native/meta
`BoltEngine.CommitCount` 和 Sync，无法回答剩余持久事务来自 placement、Authority
还是 Raft。现在在同一个三 voter、真实 bbolt、三棵真实 `backend.Local` Data 树的
fixture 上，用 bbolt 文件头 TxID 在基准前后取差，分别报告每文件事务数。

没有修改生产代码、Sync、RF3、Lease/Fencing、卷格式或确认边界；所有新增字段都是
测试基准读数。

## 方法

[whole_file_batch_bench_test.go](../fs/cluster/files/whole_file_batch_bench_test.go)
在 scalar 与 K=8 两个 lane 开始前调用一次 `cdcConsensusFixture.cut(leader)`，结束后
再调用一次。`cut` 的现有 `cdcConsensusTxID` 只读 bbolt 文件头的 meta page TxID：

- `placement-tx/file`：leader 的 `placement.db`（fixture 中的 `native.index`）；
- `authority-tx/file`：leader 的 `authority.db`；
- `raft-tx/file`：leader 的 weighted Raft `raft.db`；
- `ns-tx/file`：leader 的 native namespace `native.db`；
- `meta-commits/file` / `meta-syncs/file`：原有 leader native engine 计数。

`cut` 会等待三 voter `Applied` 收敛，因此差值包含基准期间实际落盘的事务，不把
异步后台工作算进来。

## 实测

环境：Linux 同宿主，`Intel(R) Xeon(R) Gold 6336Y`，96 个可见 CPU；
`GOMAXPROCS` 为默认；`CGO_ENABLED=0`；`-benchtime=32x -count=3 -benchmem`；
隔离根 `/srv/compactfs-xfs/disk4/mw-attribution-20261209`。每个 fixture 子目录由
基准自己删除。

### Scalar（K=1）三次

```text
ns/file        13,984,324 / 13,548,732 / 14,272,555
files/s        71.51 / 73.77 / 69.55
authority-tx   8.031 / 8.031 / 8.031 per file
raft-tx        6.031 / 6.031 / 6.031 per file
placement-tx   1.031 / 1.031 / 1.031 per file
ns-tx          2.000 / 2.000 / 2.000 per file
meta-commit    2.000 per file
meta-sync      3.000 per file
```

中位数：`13.95 ms/file`、`71.51 files/s`、`8.031` Authority Tx、`6.031` Raft Tx、
`1.031` placement Tx、`2.000` namespace Tx。

### K=8 批次三次

```text
ns/file        5,198,903 / 5,012,456 / 4,954,412
files/s        192.3 / 199.4 / 201.8
authority-tx   2.754 / 2.766 / 2.758 per file (22.0-22.1 per 8-file group)
raft-tx        0.7539 / 0.7773 / 0.7617 per file (6.03-6.22 per group)
placement-tx   1.004 per file (8.03 per group)
ns-tx          0.2500 per file
meta-commit    0.2500 per file
meta-sync      0.3750 per file
```

中位数：`5.01 ms/file`、`199.4 files/s`、`2.758` Authority Tx、`0.762` Raft Tx、
`1.004` placement Tx。相对 scalar 的中位数加速约 `2.78x`。

## 结论

1. Raft 已基本按批摊薄：scalar `6.031` → K=8 `0.762` Tx/file，约 `7.9x`。
2. Authority 只摊薄约 `2.9x`：`8.031` → `2.758` Tx/file，8 文件组仍有约 22 个
   Authority 事务。
3. placement 完全没有按批摊薄：两种 lane 都是约 `1.0` Tx/file。这说明前面的
   “一次 placement 范围”是在 Raft/命令层面，但每个文件仍有一个独立的
   begin/prepare placement 事务。
4. namespace/native 与 meta 已按批摊薄到 `0.25` Tx 或 commit/file。

因此下一轮写路径优化若仍要保留每文件 begin/prepare 的计划所有权，就不应指望
placement 自动共享；应先设计一个不会削弱 lease/CAS 边界的批量 prepare 协议。
当前不让 Sync/RF3 或确认边界换吞吐量，也不以本机 fixture 宣称正式性能。

## 仍 OPEN

- 产品多进程/多机环境的同类归因；
- 8/32 writer × K=8 的端到端 Tx 归因；
- 批量 prepare 的协议与故障窗口设计；
- 正式性能资格、跨机和掉电。

本文数据只作为同宿主控制面证据，不能替代多进程产品基准或审计资格。
