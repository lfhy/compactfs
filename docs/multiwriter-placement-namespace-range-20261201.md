# Placement 与 namespace mapping 单 ordered range（2026-12-01）

## 结论

fixed/raw 单窗口 `direct.publish_commit` 现在可以在 weighted Authority 下把
placement publication 和依赖它的 namespace mapping 放进同一条有序 Raft range：
placement 命令在前，mapping 使用精确的下一条序号；两个 native 域仍各自
Apply+Sync，RF3 receipt 验签、Lease/Fencing、CAS、quota admission 和
“WriteAt 返回即持久、可读”的边界不变。

真实三 voter 机制测试通过。绑定 `fa341224` 基线的三配对 loopback smoke A/B
（每轮 1000 × 64 KiB write，c=1）提升为 **+3.15% / +2.65% / +2.08%，中位
+2.65%**，低于历史预声明的 5% 采用门槛。因此本实现保留为正确性可用的机制，
**不宣称 20.54× 单/多 Writer 差距已修复**，也不升级为跨机或掉电资格。

## 实现

- `fs/cluster/placement/publish_batch.go`
  - `BatchCommitFunc` 接收 `[]clustermeta.DomainPayload`，保留调用方原始
    domain，不再由 placement 包改写域名字。
  - `PublishBatchWith` / `BatchExtender` 允许在 placement 命令之后追加依赖
    命令，共用同一次 `TransactBatch` 的 term、序号和哈希链。
- `fs/meta/prepared_modification.go`
  - `ModificationPreparer` 在进入 Authority gate 前预留 `mutationMu`，保持
    scalar 路径的 `mutationMu -> Authority` 锁序。
  - `PreparedModification.Bind(sequence)` 绑定精确应用序号；只有该序号
    Publish 才安装 RAM 状态。
- `fs/core/external.go`
  - `PreparedExternalCommit` / `PrepareExternalDirectAdmitted` / `BindWindow` /
    `Publish`。预排水、lease/CAS/quota 检查仍在 Authority 之前完成；mapping
    payload 在 range prepare 内按 placement 选出的 canonical ref 生成。
- `fs/cluster/files/direct_publish_commit.go`
  - 具备 weighted batch capability 和 prepared direct file 时走组合路径；
    RF3 receipt 先验签；未知结果不回落 scalar，直接 fail closed。
  - 窗口 CAS 只检查 size 和当前窗口 ref，不使用整个 inode 的
    `ExternalVersion`；否则并发 disjoint-window 写入会错误冲突。
- `cmd/server/ha.go`
  - placement batch committer 直接把 `DomainPayload` 交给
    `Authority.TransactBatch`。

## 机制测试

新增真实三 voter 测试：

- `TestDirectPublishCommitCombinedPlacementNamespaceSingleRange`
  - 一条 Raft range 内两个 payload。
  - placement v1 在前，namespace v6 mapping 在后。
  - mapping sequence = placement sequence + 1。
  - 两个域各自 native Apply/Sync，最终数据可读。
- `TestDirectPublishCommitCombinedAdmissionFailurePublishesNothing`
  - admission 拒绝时零提案、placement 对象未发布、mapping 不变。

另外通过：

- 受影响包的 normal tests。
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/cluster/placement`。
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run
  'TestDirectPublishCommit|TestDirectPublishBatch'`。

## 真实 A/B

环境：单宿主 loopback；三 Meta weighted Raft voter（120/100/80）+ 独立 Auth +
Gateway + 三 RF3 Data 进程；`metadata_engine=bbolt`、`sync_mode=backend`、
64 KiB fixed/raw、无 writeback。基线与优化各跑三轮，每轮 1000 次
`CreateData + WriteAt + Sync(true) + Close`，c=1。

| 配对 | 基线 wall | 优化 wall | 提升 |
|---|---:|---:|---:|
| 1 | 9.827 s | 9.527 s | 3.15% |
| 2 | 9.727 s | 9.476 s | 2.65% |
| 3 | 9.827 s | 9.627 s | 2.08% |

- 基线源码 `fa341224`，二进制 SHA-256
  `d431a384931b8d617906abf353f5d13bbfcf949dcfb752e8529833357e340e20`。
- 优化二进制 SHA-256
  `baded7e4eb0fefb5…`（完整值见各报告 `environment.binary_sha256`）。
- 报告目录：`/srv/compactfs-xfs/disk4/cpfs-writebatch-20261201a/`
  （`b1.json`、`b2.json`、`b3.json`、`opt1.json`、`o2.json`、`o3.json`；
  每份都有独立 summary/artifacts manifest）。
- 三轮 c=1 全部 `failures=0`，RF3 校验与 harness 清理通过。

这一轮的诊断计时还记录了 `direct.publish_commit` p50 从 3370 µs 降到
3238 µs、mean 从 7706 µs 降到 7586 µs，改善远小于“少一次 Raft 提案”的
乐观估计。说明这条 RPC 的主要时间仍在两个 native 域各自的 Apply/Sync、
Authority journal 事务和 RTT，而不是单次提案本身。

## 写路径分段计时（临时诊断，未提交）

为定位剩余串行成本，在 disk4 的 disposable worktree
`/srv/compactfs-xfs/disk4/cpfs-stage-timing-src2` 中只给基准客户端和 SDK 加了
环境变量门控计时，产品二进制仍是当前 HEAD 构建，计时改动未进入主仓库。smoke
c=1，1000 次 64 KiB write，单轮墙钟 9.206 s：

| 阶段 | 总耗时 | 每操作 |
|---|---:|---:|
| CreateData | 1.547 s | 1.55 ms |
| direct.begin | 1.495 s | 1.50 ms |
| prepare + RF3 PUT | 2.614 s | 2.61 ms |
| publish_commit | 2.715 s | 2.72 ms |
| File.Sync(true) | 0.412 s | 0.41 ms |
| File.Close | 0.392 s | 0.39 ms |

`WriteAt` 内部约 6.85 ms/op，占总量约 74%；其中 begin、RF3 上传与最终提交大致
三分。CreateData 与 begin 各约 1.5 ms，接近一条 Authority 轮次；Sync/Close 只
剩控制往返，因为服务端已短路持久工作。这说明下一项有真实希望的工作必须把
CreateData 的 namespace create 与 writerlease Acquire 合并成一条有序 range，
或把 begin 的 lease 前置到创建时；仅继续削减单次 fsync 或事务数没有依据。

证据：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-6q5ex7on/results/smoke-write-c1/`
（`CPFS_STAGE_TIMING`/`CPFS_WRITE_TIMING`），报告
`/srv/compactfs-xfs/disk4/cpfs-stage-timing-20261201e/`。该计时 worktree 不是
正式性能资格，也不包含产品改动。

## 为什么没有关闭 20× 差距

当前 c=1 每文件仍串行经过四条约 2 ms 级 Authority 命令：CreateData 的
namespace create、writerlease Acquire、placement publication、namespace
mapping，另有 RF3 上传与 Sync/Close 控制往返。本轮只把最后两条合为一条
Raft range，native 持久次数没有减少（两个独立 bbolt 库）。历史审查也表明：
单独减少 fdatasync、事务数或单条 RPC 内 CPU 都低于门槛；只有真实减少
每文件命令/轮次（例如 release+acquire 合并的 +10.74%）有可辨识收益。

因此下一阶段应继续减少每文件 Authority 命令，而不能把本轮 3% 的机制收益
写成性能关闭。跨物理机、物理掉电和正式 100k 对比继续 OPEN。

## 复现

```bash
GOMODCACHE=/root/go/pkg/mod GOPROXY=off \
python3 scripts/benchmark-multiwriter.py \
  --source-root <clean-source> \
  --binary <matching-binary> \
  --profile smoke \
  --work-root /srv/compactfs-xfs/disk4 \
  --report <disk4-report.json> \
  --summary-report <disk4-summary.json> \
  --min-free-gib 200 \
  --overwrite-artifacts
```

基线使用 `/srv/compactfs-xfs/disk4/cpfs-base-fa341224-bin`，优化侧使用当前
HEAD 构建的二进制。不得复用修复前失败的 `opt1` 结果，也不得把这次 smoke
当作正式性能资格。

