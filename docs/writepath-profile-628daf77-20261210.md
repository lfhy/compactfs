# 写路径 current-HEAD block/CPU profile：短锁准入仍是待验证瓶颈（2026-12-10）

## 结论与范围

在 clean `628daf77` 上对同一产品 ELF 重新采集 10,000 × 4 KiB、8 个独立
writer 的 CPU/block/mutex profile。结果不改变持久化边界，也不构成正式性能
资格；它是下一步单一优化前的诊断基线。

本轮 profile 支持一个明确假设，而不是结论：

- `direct.create_data_with_lease_begin_prepare` 的 create 阶段完成后，8 个
  writer 在 `handleCreateDataWithLease` 末尾等待 `s.mu` 安装 handle；
- 同一时间段，`direct.publish_commit_close` 通过 `tryLegacyDirect` 在
  `s.mu` 与 per-inode `f.mu` 下完成 publication、mapping 和 core
  fresh-Sync/Close；
- 因此不同 inode 的 final publication 仍可能被进程内全局 `Server.mu`
  串行化。该锁是资源/生命周期门禁，不是 Authority 一致性证明；缩短它不能
  替换 Raft、Lease/Fencing、CAS、RF3 或 Sync。

必须通过短锁重构、并发/失败/取消/SIGKILL 前缀测试和同一 ELF 的 A/B 才能
证明收益。本文件只记录 profile 证据，不宣称优化已实现或吞吐已改善。

## 运行与身份

```bash
python3 -u scripts/benchmark-multiwriter.py \
  --profile writepath \
  --writepath-files 10000 \
  --writepath-writers 8 \
  --pprof --pprof-runtime \
  --build-binary \
  --work-root /srv/compactfs-xfs/disk4
```

- HEAD：`628daf77f90d4dc9100bc1957e2218bad5db99bd`
- parent：`35ef02f1d2401df92e960bb1856cf2c6d19ac5f7`
- `git_status_clean=true`
- 产品 ELF：
  `73cc8027b856d604847b2a22be12d91c7f2164a48a853f119793f70d9a90200d`
- client：
  `507c5d963c52f0d5f56fb38f10718c26bae559fe162ce0cdff8e47700d83dbe7`
- report root：
  `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-kkotzvjp`
- report SHA-256：
  `66f7788b67656017e9bf253566dd0acbaec2a821f3710e8b3535a06d1d40d63b`
- profile root：
  `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-kkotzvjp/pprof-runtime-20261210`
- topology：同宿主 loopback；1 Gateway + 独立 Auth + 3 weighted Meta
  voters + 3 独立 RF3 Data + 独立 writer 进程。
- sync：strict metadata reads；raw codec；RF3 backend commit 与显式
  `File.Sync(true)` 保留。

Stage `writepath-write-n10000-c8`：

| 指标 | 数值 |
|---|---:|
| wall | 78.594 s |
| p50 | 48,652 us |
| p95 | 76,719 us |
| p99 | 91,686 us |
| failures | 0 |
| durable_close | 10,000/10,000 |
| paths.combined | 10,000 |
| full_readback | true |

profile 采集会扰动 latency；上面的 stage 数值仅用于绑定本次诊断，不用于
性能资格。

## Meta leader profile

`meta1-cpu.pb.gz`：20 s、21.89 s samples。

- syscall 6.46 s（29.51%）；
- futex 1.07 s（4.89%）；
- GC drain/span scan 等运行时工作仍是显著背景成本；
- `sync.Mutex.Lock` 出现在 create 阶段的短锁等待，但 CPU 上真正的
  blocking 不能从 CPU profile 直接量化。

`meta1-block.pb.gz` 在 focus
`handleCreateDataPrepare|handleCreateDataWithLease` 下：

| 路径 | cumulative delay |
|---|---:|
| fused `handleCreateDataPrepare` | 94.49 s |
| `handleCreateDataWithLease` | 50.86 s |
| `handleDirectBeginPrepare` | 43.63 s |
| `files.lockContext` | 61.57 s |
| create handler 末尾 `lockContext(ctx, &s.mu)` | 29.53 s |

`create_with_lease_operation.go` 的 line 323 是 publication 完成后安装
shared file/handle 的短锁。29.53 s 是 profile 采样窗口内所有 goroutine
的累计等待，不是单请求延迟，也不能直接换算成吞吐上限；但 8 个 writer
同时等待同一个 `s.mu`，与直接 final publication 在 `tryLegacyDirect`
持有该锁的时间窗一致。

`meta1-mutex.pb.gz`（20 s 采样）总 delay 22.436 s：

| 项 | delay |
|---|---:|
| `sync.Mutex.Unlock` | 14,664.96 ms |
| `sync.RWMutex.RUnlock` | 6,325.52 ms |
| `runtime.unlock` | 1,287.10 ms |

mutex profile 的调用位置包含 `handleCreateDataPrepare`、
`handleDirectBeginPrepare` 和 legacy direct final publication。它只支持
“共享状态/生命周期锁竞争”方向，不足以单独证明该锁是 wall 上限。

## Data profile

`data1-cpu.pb.gz`：20 s、4.01 s samples（约 0.2 核），
Linux syscall 2.87 s（71.57%）。`data1-block.pb.gz`：

| 路径 | cumulative delay |
|---|---:|
| `inventoryBatcher.updateLoop` | 24.39 s |
| `recordInventory` via `submit` | 1.15 s |
| `PutImmutable` payload path | 约 92 ms |

Data 依然不是唯一瓶颈：payload CPU/block 样本较小，而 inventory loop
包含常驻后台选择和单例提交等待。不能从 CPU 低占用推断 Data 不在 wall
关键路径；但本 profile 也没有证明需要先改 Data。当前更可归因的候选仍是
Meta final publication 的全局锁窗。

## 源码边界

`fs/cluster/files/server.go` 的 `tryLegacyDirect` 在调用
`s.directHandle` 期间持有 `s.mu` 和 `f.mu`。`direct.publish_commit_close`
在该窗口内执行：

1. 重新校验 lease/object/receipts 和 core external version；
2. placement + namespace 的有序 publication；
3. mapping 持久化；
4. 同一 handle 的 core fresh-Sync/Close；
5. 更新 session/handle/lease 生命周期。

`fs/cluster/files/publish_close_batch.go` 的 batch lane 同样在 publication
与 close 期间持有 `s.mu`，说明两条 final lane 都保留相同的全局锁窗。

这不是把全局锁用于分布式一致性：durable ownership 仍由 Authority
Raft/Lease/Fencing/CAS 与 placement receipts 决定。下一步若重构，只能把
进程内 map/lifecycle 校验与真正的阻塞 I/O 分开，并在每次返回前重新验证
session epoch、handle ownership、lease exact identity、quiesce/recovery
状态和 file identity；任何取消、Close、Abort 或 Quiesce 竞态都必须继续
fail closed。

## 候选与拒绝项

**候选 L1（待实现，不能提前判定 PASS）**：为
`direct.publish_commit_close` 建立短锁准入。持 per-file `f.mu` 与必要的
lease/object 本地所有权快照，在 `s.mu` 外执行 publication、fresh-Sync 和
Close；返回前重新取 `s.mu`，验证 session/handle/lease identity 未变后再
发布 handle 关闭结果或计入 recovery。Quiesce 必须等到已准入的 publication
和 close 完成，不能在 flush 开始前误判排空。

**不候选**：

- 关闭 Sync、RF3、Lease/Fencing/CAS、receipts 或 `durable_closed` 换吞吐；
- 用进程内 mutex/TTL 代替 Authority 一致性；
- 删除 file/lease/handle 的 final revalidation；
- 用 loopback profile 宣称跨机、掉电、24h 或正式性能。

## 下一步验收

1. 为短锁最终发布增加并发、session close、abort、Quiesce、取消和
   SIGKILL 前缀回归；
2. 对 final publication 的 unknown outcome 保持 `recoveryRequired` /
   fail-closed，不能返回 `durable_closed`；
3. 在 clean 源码上构建同一产品 ELF，执行 off/on 交错 10k × c8，A/B 必须
   同时比较 wall、p50/p95/p99、0 failures、全量读回和 RF3 相关性；
4. 若 wall 或尾延迟变差，回退候选，不修改矩阵凑 PASS。
