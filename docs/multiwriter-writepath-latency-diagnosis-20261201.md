# Multi-Writer 写路径延迟诊断（2026-12-01）

## 结论

当前 single-host smoke 上，一次 `CreateData + 64 KiB WriteAt + File.Sync(true) +
Close` 的 c=1 吞吐为 102.3 ops/s（9.778 s / 1000），与历史正式对比的 107.7 ops/s
一致。本轮实测排除了两个看起来最有希望、实际无效或越界的候选：

1. 把 weighted Raft 的每个 bbolt 提交从“数据页 + meta 页两次 fdatasync”改为
   `NoSync: true` 加一次显式 `db.Sync()`，同步调用减半，端到端没有变化。
2. 客户端在 `direct.publish_commit` 成功后跳过紧随其后的 `file.sync` RPC，
   被现有共享 inode handle 语义拒绝，不能保留。

因此当前写延迟的主要来源不是单次 fsync，而是每个文件仍串行经过约四条
Meta 控制/共识轮次。降低持久次数而不减少轮次，不会带来可辨识收益。

## 实测环境与基线

- 宿主：单机 loopback；三 Meta weighted Raft voter（权重 120/100/80）+ 独立
  Auth + Gateway + 三 RF3 Data 进程；`metadata_engine=bbolt`、`sync_mode=backend`、
  64 KiB chunk、raw codec、无 writeback。
- 工作根：`/srv/compactfs-xfs/disk4`（nvme0n1）。
- 基线源码：clean detached `c6e3dc14`（`/srv/compactfs-xfs/disk4/cpfs-base-c6e3dc14`）。
- 基线二进制 SHA-256：
  `da0d579b87b45eeb6524472ef4b48fce9b4c99807b6bad16b63c0deddce0cd7f`。
- 基线报告：`/srv/compactfs-xfs/disk4/cpfs-rumen-ab-20261201a/base2.json`
  （`success=true`，stage 全覆盖，进程/端口清理由 harness 报告）。

| stage | wall | 吞吐 | p50 |
|---|---:|---:|---:|
| write c=1, 1000 × 64 KiB | 9.778 s | 102.3 ops/s | 9,404 µs |
| write c=2, 1000 × 64 KiB | 7.825 s | 127.8 ops/s | 15,125 µs |
| append c=1, 1000 | 10.078 s | 99.2 ops/s | 9,979 µs |

历史正式 10k 对比为 `107.676 vs 2211.629 ops/s`（`8cd3639`，仍 OPEN）；本轮
smoke 不是性能资格，只用于定位。

## 候选 A：weighted Raft bbolt 单屏障，未采纳

实现内容（本工作树试跑后已回退，未提交）：

- `utils/raft` 的 `weighted-raft.db` 以 `NoSync: true` 打开；
- 五处写事务（启动初始化、`persistStateLocked`、WAL compaction、snapshot install、
  snapshot anchor）统一走 `durableUpdate`：一次 `db.Update` 后显式 `db.Sync()`；
- 语义意图是保持“发布 hard state / ACK 前已持久”，只去掉 bbolt 的数据页与
  meta 页两次 fdatasync 中的一次。

验证：`CGO_ENABLED=0 GOWORK=off go test ./utils/raft -count=1` 通过（27.884 s），
包含真实三节点 SIGKILL、snapshot+tail 两次重放等现有崩溃用例。

真实 A/B（同一 harness、同一参数、顺序执行两次）：

| stage | baseline | 单屏障 | 变化 |
|---|---:|---:|---:|
| write c=1 | 9.778 s / 102.3 ops/s | 9.877 s / 101.2 ops/s | −1.0%（噪声内） |
| write c=2 | 7.825 s / 127.8 ops/s | 7.825 s / 127.8 ops/s | 无 |
| append c=1 | 10.078 s / 99.2 ops/s | 9.977 s / 100.2 ops/s | +0.5%（噪声内） |

优化二进制 SHA-256：
`4cd5fab1339dfff23f2834ed32cf4e16c0d248acceb882961c054dbe6f92b498`；
报告：`/srv/compactfs-xfs/disk4/cpfs-rumen-ab-20261201a/raft-barrier.json`。

结论：不采纳。减少 weighted Raft 的 fdatasync 不改变端到端写延迟，说明该层同步
不在关键串行路径上，或与其它等待重叠。

## 候选 B：客户端跳过冗余 `file.sync`，被现有边界拒绝

设想：`direct.publish_commit` 返回 `BackendDurable=true`，客户端在成功后把
`Sync(true)` 变为本地 no-op，省掉一次控制往返。实现后新增回归在本机 fixture 中
按预期跳过 RPC；但完整 `fs/cluster/files` 包测试暴露了既有安全测试失败：

`TestDirectWriteDoesNotHideOtherHandleMutationSync`：服务端按 inode 共享同一个 core
handle，另一个 session 的 `SetAttr` 修改可能尚未同步；任何本地“已持久”证明都不能
代替一次 fresh `file.sync`。这说明跳过 RPC 会把其它 writer 的元数据变更藏起来，
属于正确的拒绝，而不是可以放宽的测试。

结论：回退，不采纳。若未来要省这次 RPC，必须让服务端在本次响应中给出可跨
session 验证的精确持久代次，而获取该证明本身仍需要一次服务端交互。

## 已能定位的延迟结构

- 每个新文件写至少串行四条 Meta 控制/共识轮次：`CreateData`、`direct.begin`、
  `direct.prepare`、`direct.publish_commit`（其内部仍是 placement publication 与
  namespace mapping 两笔 Authority 事务），随后还有 `file.sync` 与 `file.close`。
- smoke 的 `create` c=2 阶段 256 次仅耗时 0.56 s（约 2.2 ms/op，单条 create 轮次），
  与 c=1 写 9.8 ms/op 的“四轮串行”结构一致。
- 载荷从 256 B 到 64 KiB 基本不改变 c=1 吞吐（历史 smallwrite 与本次 smoke），
  所以数据字节不是主因；Data RF3 上传与元数据轮次重叠。
- 历史 sync syscall 诊断显示同步系统调用全局 union 仅约 21.7% wall，且本轮的
  fsync 减半实验无变化，进一步支持“轮次而非字节/同步次数”是结构瓶颈。

## 下一个优化方向（必须用 c=1 证明）

要让 c=1 明显提升，必须减少每文件的串行共识轮次，而不是继续削减单点 CPU 或
fsync：

1. 把 `direct.begin` 与 `direct.prepare` 的两个 Authority 命令放进同一次有界
   Raft range（混合域 batch 已存在；需 Files 消费方真正接线，并按原 lease/cut/
   placement 语义保持精确前缀）。
2. 把 placement publication 与 namespace mapping 纳入同一次有序 range；两条
   native Apply 仍分别持久，只合并 Raft proposal/quorum 轮次。
3. 任何变化都必须保持“确认即持久”：RF3 receipts、lease/fence/CAS、native Sync、
   Applied 水位和失败时 fail-closed 不变；A/B 需预先声明阈值，且以真实
   `app commands per completed file` 下降为准，不接受仅微基准改善。

本记录只证明上述两个候选的边界，不宣称 20 倍差距已修复，也不升级为跨机或
物理掉电资格。

## 复现命令

```bash
# 基线（clean worktree）
GOMODCACHE=/root/go/pkg/mod GOPROXY=off \
python3 scripts/benchmark-multiwriter.py \
  --source-root /srv/compactfs-xfs/disk4/cpfs-base-c6e3dc14 \
  --binary /srv/compactfs-xfs/disk4/cpfs-base-c6e3dc14-bin \
  --profile smoke --work-root /srv/compactfs-xfs/disk4 \
  --report /srv/compactfs-xfs/disk4/cpfs-rumen-ab-20261201a/base2.json \
  --summary-report /srv/compactfs-xfs/disk4/cpfs-rumen-ab-20261201a/base2-summary.json \
  --min-free-gib 200
```

优化侧以同一 harness、同一参数运行，只替换 `--binary`、`--source-root` 和报告路径。

