# 写路径 legacy direct 文件锁等待 A/B：中立并回退（2026-12-10）

## 目的

`docs/writepath-lock-context-ab-82c0d22a-20261210.md` 之后，mutex profile 把
`files.(*Server).tryLegacyDirect` 列为最大争用来源。该函数在持有 `Server.mu`
时调用 `f.mu.Lock()`；如果同一文件的另一个操作（prepare/publish/close）
正持有文件锁，等待者会连带阻塞所有 session 的 `Server.mu` 获取。

本实验只验证一个最小改动：把该等待改成与 `file.close` 相同的模式——在
`Server.mu` 下 `TryLock`，失败则释放 `Server.mu`、短轮询后重新做
session epoch / handle / file 身份校验；执行 `directHandle` 时仍同时持有
`Server.mu` 与 `f.mu`。它不改变锁序、租约、Sync、RF3、CAS、卷格式或确认边界。

这是同宿主 loopback 诊断，不是正式性能或跨机证据。

## 方法与源码

- 基线：clean `7bca95c9`，独立 detached worktree
  `/srv/compactfs-xfs/disk4/wt-base-7bca95c9`，产品 ELF
  `63bca73e3186db899eee6607e1661d524b2d60026c2fe99b7b3e523d799e36a8`。
- 候选：同一提交上的工作树改动（未提交），产品 ELF
  `5dceaadd97c4ecae7cc5b44a4559e0c9ac53425d806e114de5d284b1bf03ec85`。
- 矩阵：`--profile writepath --writepath-files 10000 --writepath-writers 8`，
  10,000 个 4 KiB 新文件，8 个独立 SDK writer 进程。
- 每个 run 使用 fresh 三 Meta + 三 RF3 Data，隔离根均在
  `/srv/compactfs-xfs/disk4`。
- 两组交替：baseline → candidate → candidate → baseline。

## 结果

| 组 | wall (s) | p50 (µs) | p95 (µs) | p99 (µs) | 失败 | report SHA-256 |
|---|---:|---:|---:|---:|---:|---|
| base-1 | 77.738 | 48,652 | 75,214 | 89,888 | 0 | `3c272999...` |
| cand-1 | 77.450 | 48,652 | 75,214 | 91,686 | 0 | `b24a5ecd...` |
| cand-2 | 78.275 | 48,652 | 76,719 | 91,686 | 0 | `0fc8a896...` |
| base-2 | 77.356 | 48,652 | 75,214 | 89,888 | 0 | `03d3c484...` |

中位数：

- wall：77.547s → 77.863s，约 **+0.41%（变慢）**；
- p50：48,652µs → 48,652µs，不变；
- p99：89,888µs → 91,686µs，约 **+2.0%（变差）**。

四轮都 `success=true`、`failures=0`；RF3 seed checkpoint 对 20,000 个后端对象
路径做三份 SHA-256 关联并通过。该 checkpoint 只覆盖显式 seed 数据，不是逐次
写回执或持久性证明。

## 证据根

| run | 根 | report SHA-256 |
|---|---|---|
| base-1 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-y0ndbxd4` | `3c272999fcdccef4854aa4000291c481e4163dc565b8083b5f5102f34c8c570b` |
| cand-1 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-i20vzdgt` | `b24a5ecd02342275898f651bbf7ecb06db527967c0a6cbd9f45624757fa81763` |
| cand-2 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-06a61dje` | `0fc8a8966fbb91438a73999148c1783f39526413f8fe850b2f046e39c081b353` |
| base-2 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-nr5tgeu9` | `03d3c484c80b88c38ff4b423cc8115d289a833fe85e43454a10c7947a144b31b` |

## 结论

- 候选把 `Server.mu` 的等待时间移出临界区，但 10k×c8 的墙钟不变、p99 略差。
  这说明本矩阵的 wall 由 Authority/Raft 的持久化流水线决定，而不是
  `f.mu` 等待期间的全局状态锁。mutex profile 的高 delay 不等于吞吐上限。
- 候选已完全回退，HEAD/工作树保持 `69c4f55f`（本记录提交前）。没有代码或
  默认配置变化。
- 下一步：先确认当前产品写路径是否真的走到 deferred native/WAL 合并，再评估
  “每文件两个有序 range + 每 range 一次本地持久化”的协议融合；任何方案都要有
  崩溃前缀证明和同 ELF A/B，且不能关闭 Sync/RF3/Lease/CAS。

同宿主 loopback，不是跨物理机、掉电或正式性能资格。

