# Scalar whole-file write coalescing（HEAD `acfed92a` + review，2026-12-09）

本记录只覆盖写路径 P0 的第一刀：把**同一 Client 上并发的 scalar
`CreateDataWriteClose`** opt-in 聚合到已经过真实测试的 K≤8
create/prepare/publish batch 协议。它不是新的共识路径、不是新的持久化边界，也不是服务端
跨 RPC 排队。

## 1. 为什么在 Client，而不是跨 RPC 的 Server 队列

scalar 全文件流程在两段之间必须把响应交还客户端：

```text
create + first-write lease + begin/prepare  ->  client 上传 3×RF3 PUT  ->  publish/mapping/close
```

服务端若要把两个互不相关的 scalar 请求合成一个 batch，只能扣住第一个
create/prepare 响应，等第二个请求到达；这会改变 scalar 的响应所有权、取消与超时语义，
而且无法在 upload 边界之后仍保持原请求身份。当前实现因此把聚合放在 `files.Client`
的 scalar API 入口：组内每个请求仍独立拥有 session/handle、lease、fence、epoch、CAS、
descriptor、RF3 receipts 和最终 `durable_closed`，聚合只决定“这一次调用走 batch 协议”。
服务端没有新增方法、wire 字段、卷格式或 capability。

## 2. API 与边界

```go
client.EnableWholeFileCoalescing(window, maxItems)
client.DisableWholeFileCoalescing()
```

- `window <= 25ms`，`2 <= maxItems <= 8`；要求当前连接已协商
  `WholeFileCloseBatch`，否则返回 `ENOTSUP` 且不改变 Client。
- 默认关闭。单请求在窗口结束后仍走原 scalar fused lane（
  `direct.create_data_with_lease_begin_prepare` + `direct.publish_commit_close`），
  不额外增加 batch RPC。
- 队列 `maxItems*4` 有界；队列满时该调用直接回到 scalar lane，不阻塞、不放大内存。
- 仅按 `(parent, generation)` 分组；不同 parent 或重连 generation 永不合并。
- 每批 dispatch 串行：服务端 create batch 按 session close ticket 串行化，同一 Client
  并发两个 batch 会退化为逐项 scalar；串行 dispatch 保持 batch 语义。
- 组内某请求在 dispatch 前已取消：不产生任何服务端 mutation。
- dispatch 后调用方取消：结果归属通过每请求一次的握手交给 batch 一侧，已创建但未确认的
  handle 由 coalescer 以普通 `file.close` 释放；绝不重放 final 请求。
- 批次返回**确定且尚未取得任何所有权**的拒绝（例如两个并发请求同名，client 在 wire 前
  返回 `EEXIST`）：逐请求重跑 scalar，使无关名字仍成功，失败项仍失败。任何
  `ErrIndeterminate`、transport error 或有 handle/Closed 的结果都不重跑。
- `Client.Close` 先停 coalescer（取消 in-flight、失败排队请求、等待清理），再走原
  session.close / RPC 关闭。

## 3. 正确性测试

`fs/cluster/files/whole_file_coalescer_test.go` 使用真实三 voter Authority + 三棵
`backend.Local` Data 树的 fixture：

- `GroupsConcurrentScalarCalls`：4 个并发 scalar 调用只产生 1 次
  `create_data_with_lease_batch`、1 次 `direct.begin_prepare_batch`、1 次
  `publish_commit_close_batch`，0 次 scalar create/final；4 个 inode 互异、namespace
  entry 与请求名一一对应、每个文件逐字节读回、每文件仍 3 个 RF3 PUT。
- `LoneCallUsesScalarLane`：窗口到期后的单请求仍走 fused scalar + scalar final，
  不产生 batch create。
- `IsolatesDuplicateName`：两个并发同名请求 → 1 成功 1 `EEXIST`；批次在 wire 前被拒绝，
  fallback 逐项执行，成功项读回。
- `CancelledWhileQueued`：排队中取消不产生任何服务端调用、不创建名字，返回
  `context.Canceled`。
- `UnknownFinalACKIsNotReplayed`：final batch 链路丢失 → 两项都不得报告
  `durable_closed`，final RPC 只发 1 次，不回落 scalar final。
- `PartialPrepareFailsClosed`：partial prepare 回复 → 两项 fail closed，不进入 final，
  不回落 scalar final。
- `RequiresBatchCapability`：旧 peer 无 batch capability 时 enable 返回错误且不留状态。

`-count=3` PASS 13.018s；focused race `-count=1` PASS 5.898s；完整
`fs/cluster/files` 包 PASS 124.263s。

## 4. 同宿主真实 A/B（隔离 disk4）

环境：`/srv/compactfs-xfs/disk4/coalesce-bench-20261209`，三 voter + 三棵真实
`backend.Local` Data 树，真实 bbolt Authority/native/placement/meta；
`BenchmarkDirectWholeFileConcurrentWriteLanes`，fixture `MaxPlans=1024`（该矩阵历史口径），
4 KiB unique payload，全部 `WholeFileClosePathCombined` + `durable_closed`，最后一个文件
逐字节读回。

| lane | writers | files/s | ms/file | proposals/file | meta-syncs/file |
|---|---|---|---|---|---|
| scalar baseline (64x) | 1 | 60.84 | 16.437 | 3.016 | 3.000 |
| scalar + coalesce 200µs (64x) | 1 | 65.98 | 15.156 | 3.016 | 3.000 |
| scalar baseline (64x) | 8 | 90.37 | 11.065 | 3.006 | 3.000 |
| scalar + coalesce 200µs (64x) | 8 | **187.3** | **5.339** | **0.3867** | **0.3809** |
| explicit K=8 batch (8x) | 8 | 222.8 | 4.489 | 0.8203（每 8 文件一组） | 0.8125 |

32 writer（`-benchtime=32x`）：

| lane | files/s | ms/file | proposals/file | meta-syncs/file | p50 / p99 |
|---|---|---|---|---|---|
| scalar baseline | 95.42 | 10.480 | 3.007 | 3.000 | 328ms / 491ms |
| 队列上限=maxItems（负例） | 87.78 | 11.393 | 2.234 | 2.227 | 214ms / 2059ms |
| 队列上限=maxItems*4 | **162.9** | **6.137** | **0.5049** | **0.4951** | 195ms / 247ms |

结论：

- 8 writer scalar 从 90.37 提升到 187.3 files/s（2.07x），proposal 从 3.006 降到
  0.387/file，meta-sync 从 3.000 降到 0.381/file，达到显式 K=8 lane 的约 84%。
- 32 writer 从 95.42 提升到 162.9 files/s（1.71x）；低于 8 writer 的扩展效率，因为
  `maxItems=8` 固定，32 个调用被串行拆成多组，后组等待前组完成。
- 第一轮 32-writer 负例把队列设为 `maxItems`，16 个以上 writer 溢出回 scalar，混合执行
  反而 87.78 files/s；该负例保留，证明“有界队列满时回退”语义正确但吞吐会被稀释。
- 单 writer 仍走 scalar lane，窗口只增加 ≤200µs；两次差异在噪声范围。
- 这不改变“确认即持久”：每个文件仍需自己的 3 个 RF3 PUT、receipts 校验和
  `durable_closed`；coalesce 只合并控制命令的提交范围，未关闭任何 Sync、未降 RF3/Lease、
  未改卷格式。

## 5. 仍未闭合

- 默认化：当前 opt-in，未在 FUSE/Afero/NBD 产品路径接线，未跑正式 1k/10k/100k 多进程
  old/new 对比。
- 跨进程/跨 Client：每个 Client 独立聚合，多进程客户端不会跨进程合批。
- 32+ writer 的组间串行延迟（p99 247ms）与 9+ 组队列策略仍需调优；不能把本轮 32-writer
  同宿主结果当作正式性能资格。
- 固定成本（proposals/entries 中仍有每批 3 proposal + 5 entry）与 group commit 的
  same-domain 冲突仍未解决；任何进一步合批都必须先证明 committed/Pending 崩溃前缀与重放。
- 跨物理机、物理掉电、24h retention、正式性能仍 OPEN。

## 6. 产品配置接线（2026-12-09，HEAD `b430916f` + 本步）

coalescing 现在通过共享存储配置到达 FUSE/Afero/NBD 使用的同一条远端 Open
路径，但**默认仍然关闭**，也没有在任何产品多进程负载上取得正式性能资格。

- `fs/option`：`RemoteConfig.WholeFileCoalesce *WholeFileCoalesceConfig`，
  字段 `Window`、`MaxItems`；`WithRemote` 在应用选项和每次安装时都深拷贝策略，
  caller 与其他 runtime 都不能别名改写。
- `cmd/storage`：`--client-whole-file-coalesce-window` /
  `--client-whole-file-coalesce-max`，TOML 为
  `whole_file_coalesce_window` / `whole_file_coalesce_max`（mount 用
  `storage.remote`，blk 用 `block.storage.remote`）。默认 window=0（关闭）、
  max=8；window 正数时要求 0<window≤25ms 且 max∈2..8。window=0 时即使 max
  保持默认也不启用，手工构造 Profile 不会因 max 在校验后被丢弃而失败。
- 只在远程 mount/blk 接受；本地 profile 显式给出正窗口会报错，避免“配置了但静默
  无效”。
- `fs/cluster/files.Open` 在 `Dial` 成功后应用策略；服务端未通告 whole-file
  batch capability 时返回 `ENOTSUP` 并先关闭 client，绝不静默退回 scalar 却假装
  已启用。
- 接线测试 `open_coalesce_test.go` 走生产 `Open`：正例断言 `*Client` 的
  coalescer 已安装；负例用不通告 capability 的 peer 断言 `Open` 返回
  `ENOTSUP` 且不返回 storage handle。
- 配置测试覆盖 mount/blk TOML、非法窗口/容量、默认关闭与本地拒绝。

本步不新增服务端方法、wire、卷格式、capability、Sync/RF3/Lease/CAS 或
`durable_closed` 语义。仍未闭合：真实 1k/10k/100k 多进程 old/new 对比、
跨 Client/跨进程聚合、默认化决定、32+ writer 尾延迟、跨机、物理掉电、24h 与
正式性能资格。

## 7. 产品路径 A/B（2026-12-09，HEAD `2817e866`）

真实产品 SDK + 三 voter/三 RF3 + Gateway proxy，一个进程 N 线程共享一个 Client，
1,000×4 KiB 同父目录：c1 110.54→96.83、c2 149.83→127.06、c4 158.86→168.75、
c8 **160.73→218.47 files/s（1.36x）**，p99 118.6→59.3ms。32 个分散父目录时
c8 反降 157.56→111.20（batch 只接受单一 parent，窗口内难成组）；独立 writer
进程（每进程一 Client）c8 152.72→153.98，无收益。默认仍关闭；详见
[writepath-coalescing-product-ab-20261209.md](writepath-coalescing-product-ab-20261209.md)。
