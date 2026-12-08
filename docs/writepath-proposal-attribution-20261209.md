# 整文件写路径的 Authority proposal 归因（2026-12-09）

## 目的

上一轮只读归因报告了 `authority.db` 的 bbolt 事务数，却无法回答“每文件到底提交了
几个 consensus proposal、每个 proposal 带几个命令”。本轮给 `Authority` 增加只读
诊断计数 `ProposalCount() (calls, entries)`，在现有 scalar/K=8 整文件 A/B 上直接
报告 `proposals/file` 与 `proposal-entries/file`。

没有修改 proposal、Apply、journal、Sync、RF3、Lease/Fencing、CAS、确认边界或卷格式。
计数器只在 proposal 调用前累加，失败/不确定的调用也会被计入，因此它是归因读数，
不是成功凭据。

## 实测

环境：同宿主 Linux，Intel Xeon Gold 6336Y（96 CPU），`CGO_ENABLED=0`，
`-benchtime=16x -count=2`，隔离根 `/srv/compactfs-xfs/disk4/mw-domain-attr-20261209`，
三 voter 真实 bbolt + 三棵真实 `backend.Local` Data 树。

### Scalar（两次）

```text
proposals/file          3.062 / 3.062
proposal-entries/file   5.062 / 5.062
authority-tx/file       8.062 / 8.062
raft-tx/file            6.062 / 6.062
placement-tx/file       1.062 / 1.062
ns-tx/file              2.000 / 2.000
meta-commits/file       2.000 / 2.000
meta-syncs/file         3.000 / 3.000
files/s                 67.93 / 71.95
ms/file                 14.72 / 13.90
```

### K=8 批次（两次）

```text
proposals/file          0.383 / 0.383   (3.06 个 proposal / 8 文件组)
proposal-entries/file   2.383 / 2.383   (19.1 个命令 / 组)
authority-tx/file       2.758 / 2.758   (22.1 个 bbolt Tx / 组)
raft-tx/file            0.758 / 0.758
placement-tx/file       1.008 / 1.008
ns-tx/file              0.250 / 0.250
meta-commits/file       0.250 / 0.250
meta-syncs/file         0.375 / 0.375
files/s                 190.3 / 196.4
ms/file                 5.26 / 5.09
```

## 结论

1. 批次 lane 已经按批合并 proposal：8 文件的 19 个应用命令进入约 3 个 proposal，
   不再是一文件一 proposal。
2. 但 `authority.db` 仍是每文件 ~2.76 个事务，因为 Authority 的设计边界是
   **每条 journal entry / `DomainApplied` 单独持久化**（见 `fs/cluster/authority/AGENTS.md`：
   “journal entries, DomainApplied, commands … stay per-entry”）。一个 19 命令的 proposal
   约写 22 个 bbolt 事务，正好等于 1 次 committed-range + 每命令一次 applied 状态。
3. 因此 scalar 的 8.06 Tx/file ≈ 3 次 committed-range + 5 次 per-command applied；
   批次把 proposal 摊薄了 ~8x，却只把 Authority 事务摊薄 ~2.9x。
4. 这就是“慢”的实际来源：单文件 3 个 proposal、5 个命令、8 个 Authority 事务、
   6 个 Raft 事务，再叠加 3 次 meta sync 与 RF3 上传。缩短它只能减少“每文件命令数”
   或合并并发 writer 的 proposal；不能把 per-entry journal/durability edge 换成
   batch 内一次状态写，除非同时重新审阅 committed/Pending 崩溃前缀语义。

## 下一实现边界（未在本步实施）

- 第一优先：把 scalar 的 create+lease 与 begin+prepare 计划并入同一个有序范围，
  减少 1 个 proposal / 2 个命令；需要证明 descriptor/plan 不依赖已 Applied 的 namespace。
- 第二优先：并发 writer 的 proposal 组装层（group commit），每个 caller 仍等待自己的
  entry 提交并 Apply 后才确认；不能用 ack-side 延迟或关闭 Sync 换吞吐。
- 任何“一个 bbolt Tx 写多条命令 applied”的方案都必须先给出崩溃前缀语义与
  Pending 可见性证明，再改测试；当前不删/不弱化相关 crash 测试。

## 仍 OPEN

跨物理机、物理掉电、生产 24h retention、SAID 正式性能与 100 万文件资格上限之外
的扩展仍不成立；本文件只是同宿主可复现的控制面归因。
