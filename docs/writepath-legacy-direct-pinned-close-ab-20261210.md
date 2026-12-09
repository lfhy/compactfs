# 写路径 legacy direct file pin：协议降级且净变慢，回退（2026-12-10）

本记录是 P1-B 的唯一一次实现尝试。`docs/writepath-block-mutex-profile-ddede0b2-20261210.md`
把 `files.(*Server).tryLegacyDirect` 在持 `Server.mu` 时执行整个
`direct.publish_commit_close` 列为 leader 的主要非空闲等待（`lockContext`
68.77s/15s，全部为 `s.mu`）。候选按计划把 session/handle/lease 校验留在短
`s.mu` 内，pin 住 `sharedFile` 并计入 mutation，释放 `s.mu` 后仅持 `f.mu`
执行 durable 发布，最后重新取 `s.mu` 做精确 lease 删除与 close 簿记。

结论先行：**候选让 wall 变慢约 2.9%，p50 变慢约 5.1%，并引入了原本为 0 的
`create_lease_fallback`，属于协议降级；已完全回退，HEAD/工作树保持
`ad9eac89` 之后无代码变化。** 尾部 p99 改善不足以抵偿均值与协议形态的倒退。

## 候选实现（已回退）

- `sharedFile.pinned`：在 `s.mu` 下 pin；close/session-close/batch/普通
  file/direct 请求在 pin 期间等待，retire/evict 看不到 `refs==0`。
- `direct.publish_commit_close`（仅 fused whole-file 能力开启时）在 `s.mu`
  下完成 session/epoch/handle/lease 精确校验与 `beginMutationLocked`，
  然后执行 `runPinnedPublishCommitClose`。
- 发布在只有 `f.mu` 时执行 `PublishBatchWithProof`（Authority 提案、Raft
  quorum/fsync、RF3 回执、native publish），之后取 `s.mu` 完成
  `dropLease`/`closeHandleLocked`/closed-handle tombstone。
- lease 增加 `inflight/dropPending/dropCommitted`，撤销在发布在途时延迟到
  owner 结束后再销毁；`finishLeaseFlightLocked` 统一清 pin 与 mutation。
- 锁序：`f.mu -> s.mu`（仅簿记）与既有 `s.mu -> f.mu.TryLock` admissions
  不构成环，因为同文件的 pin 排除了阻塞式 `s.mu -> f.mu.Lock` 持有者；
  rename/evict/closeRetiredFile 均不把 `f.mu` 嵌套在 `s.mu` 等待里。

新增的同包测试（当时全部 PASS，随回退删除）：

- `TestWholeFileFinalReleasesStateLockDuringPublication`：发布暂停时，不同
  inode 的 `direct.begin` 2s 内完成。
- `TestWholeFileFinalPinsQuiesceUntilCloseBookkeeping`：Quiesce 在 pin 期间
  不完成，簿记结束后完成。
- `TestWholeFileFinalPinsSessionCloseUntilBookkeeping`：session close 不提前
  完成；结束后 `mutationOps=0`、所有 `pinned=0`、读回一致。
- `TestWholeFileFinalCancellationClearsPinAndLease`：取消后 pin/mutation/lease
  被清理，后续 Quiesce 与新 final 仍成功。

验证：`TestWholeFile|TestCreateDataWriteClose|TestPublishCloseBatch|TestDirectPublishCommit|TestDirectBegin`
`-count=1` PASS 82.618s；`-race -run TestWholeFileFinal` PASS 6.433s。

## A/B

矩阵：`--profile writepath --writepath-files 10000 --writepath-writers 8`，
10,000 个 4 KiB 新文件，8 个独立 SDK writer 进程；每轮 fresh 三 Meta
（weighted）+ 三 RF3 Data；隔离根全部在 `/srv/compactfs-xfs/disk4`。两组交替：
base → cand → cand → base。

- 基线：clean `ad9eac89`，独立 detached worktree
  `/srv/compactfs-xfs/disk4/cpfs-writepath-pinned-20261210/base-src`，产品 ELF
  `63bca73e3186db899eee6607e1661d524b2d60026c2fe99b7b3e523d799e36a8`
  （与既有 `7bca95c9` 基线 ELF 相同）。
- 候选：同一提交上的未提交工作树，产品 ELF
  `4de05dc0f753a0bca65c74cb9b7e95e1bbf7951431319a1e9d78b663b29ca273`。

| 组 | wall (s) | ops/s | p50 (µs) | p95 (µs) | p99 (µs) | 失败 | combined / fallback | report SHA-256 |
|---|---:|---:|---:|---:|---:|---:|---|---|
| base-1 | 78.174 | 159.064 | 48,652 | 76,719 | 89,888 | 0 | 10,000 / 0 | `5a641b3b...` |
| cand-1 | 81.307 | 152.633 | 51,630 | 62,936 | 73,739 | 0 | 9,986 / 14 | `c9a22fca...` |
| cand-2 | 80.021 | 156.040 | 50,617 | 58,143 | 66,788 | 0 | 9,975 / 25 | `78de9c2e...` |
| base-2 | 78.595 | 158.761 | 48,652 | 76,719 | 91,686 | 0 | 10,000 / 0 | `0c239dac...` |

中位数：wall 78.385 → 80.664s（**+2.91%**）；p50 48,652 → 51,124µs
（**+5.08%**）；p99 90,787 → 70,264µs（-22.6%）。四轮均 `success=true`、
`failures=0`、`full_readback=true`。

## 关键发现：并发发布触发 fused create/prepare 降级

对照组 10,000/10,000 走 `combined` 且 `create_lease_fallback=0`；候选两轮分别
14 和 25 个文件退回旧的 `create_lease_fallback` 路径。发布范围不再被
`Server.mu` 串行后，多个 writer 的 placement/namespace range 更容易在同一
Authority 上冲突，fused create/prepare 返回 busy 并回退到多 RPC 路径，每个
文件多出持久边界。这部分抵消并超过了锁等待移出的收益。

这说明 profile 的高 mutex delay 主要来自“短临界区、高排队”，并不等于
吞吐上限；在当前协议下，每文件 4 次 Authority/Raft 有序持久边界仍是 wall
的决定因素。该负结果与此前
`docs/writepath-lock-context-ab-82c0d22a-20261210.md`、
`docs/writepath-legacy-direct-file-wait-ab-69c4f55f-20261210.md` 一致。

## 回退

候选的 7 个文件改动与 2 个新文件全部撤销；回退后 `git status --short` 为空，
HEAD 仍为 `ad9eac89`。A/B 证据根保留：

- `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-fyl6u2xz`（base-1）
- `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-zk671jlc`（cand-1）
- `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-x6y6842i`（cand-2）
- `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-zch9tcv9`（base-2）

另有被中断的同参数尝试留下空根
`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-27dhn5lb`，未计入结果。

## 不宣称

同宿主 loopback、单次 10k×4KiB c8 诊断；不是跨机、物理掉电、24h 或正式
性能资格。没有代码、默认配置、wire、卷格式、Sync/RF3/Lease/Fencing/CAS 或
确认边界的变化被保留。

