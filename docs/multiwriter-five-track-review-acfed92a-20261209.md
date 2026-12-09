# Multi-Writer 五条线复核与执行计划（HEAD `acfed92a`，2026-12-09）

本文件只对齐源码、提交、实测与仍未闭合的边界，不新增 PASS。复核开始时仓库根分支
工作树干净，HEAD 为 `acfed92a`；`/root/compactfs-authority-engine2` 也干净，停在
`7dd4e39d`，其 HashiCorp runtime 提交已被主树后续实现覆盖，不 cherry-pick。

此前的 `multiwriter-execution-plan-20261209.md`（`1f2c0aa5`）和
`multiwriter-five-track-status-20261209.md`（`88730398`）仍保留原始时点，但其中
W1–W5、serving drain、外部 supervisor（test-owned）和 RAID/EC 在线故障已经推进。
当前应按本文件重排。

## 1. HashiCorp Authority 生产切换

**已闭合的同宿主真实进程范围**

- engine identity、FSM hook、mTLS transport、逐成员 peer pin；真实三进程选主、
  serving leader SIGKILL、replacement activation、同根重启追平、旧 writer 拒绝。
- 真实源 capture → conversion → seed → serving → pre-cut 读回 → post-cut 写；
  weighted 与 HashiCorp 的 serving drain 三进程生命周期。
- 外部 supervisor 已有一个**测试自有** helper 进程，独占 `start/kill/restart/shutdown`
  并真实信号/reap 三个产品 Meta 子进程；已修复 drain 已 apply 而 ACK 被 generation
  retirement 丢掉的真实窗口。
- replicated deletion fence W1–W5：控制记录、快照版本、Authority prepare 内提交点门禁、
  在线 GC begin/end、leader change 下同 fence 拒绝发布、operator exact end、
  publish-before-commit 孤儿在真实三 Data 根上的在线清理。
- 真实 netns/veth/iptables 的 follower 隔离、多数派继续提交、无多数派拒绝、更高 term
  replacement、旧 leader 拒绝，以及单向/半连接（conntrack reply-only）隔离。

**仍未闭合**

- `BeginServingDrain` 仍只允许 contacted leader 自 drain；follower barrier + leader
  forwarding 是明确拒绝，不是生产可用语义。
- “外部 supervisor” 仍是 test-owned helper，不是 systemd/Kubernetes/operator；
  双人审批、凭据轮换、停进程前后的运维审计均未实现。
- 动态 `AddVoter`/`RemoveServer`、成员移除后的 manifest/mTLS pin 更新、>3 成员。
- 跨物理机、物理掉电、生产 24h retention、正式性能资格。

## 2. started-rollback 真实生命周期

**已闭合同宿主产品范围**

- `prepare → owner_drained → target-stop RPC ×3 → target_stopped + proof →
  control copies → three control-only Meta → proof-bound quarantine → End → closed`。
- coordinator 在 owner_drained、部分 stopped marker、全部 marker 后、inventory/proof
  前后 SIGKILL 的恢复；2 成员 runtime set 拒绝；legacy/product CLI 对 started 的 rollback
  在 rename 前 fail closed。
- migration hold 下 retired leader 的 serving drain、leader SIGKILL、replacement、
  同根重启、exact End、fence clear 与重新 serving。

**仍未闭合**

- 生产 supervisor 驱动的完整 started-rollback 组合演练；当前仍由测试 fixture 持有
  进程生命周期。
- >3 成员、动态移除、跨物理机、物理掉电、正式性能。

## 3. 写路径性能

当前 HEAD 的 disk4 受限 profile（`writers=1-files=1`，64x）重新确认：

```text
14.126 ms/file, 70.79 files/s
3.016 proposals/file, 5.016 entries/file, 3.000 meta-syncs/file
CPU: Syscall6 30.64%; bbolt DB.Update cum 25.43%; JSON Unmarshal cum 10.98%
```

这是一轮同宿主诊断，不是正式资格。已有匹配矩阵仍是：8 writer 约 97–102 files/s，
32 writer 约 95–97，K=8 batch lane 约 190–200；并发 prepared create 已不再被全局
namespace mutation 写锁串行，但 `proposals/file`、`meta-syncs/file` 没降。group commit
对同 domain caller 仍确定返回 `ErrGroupCommitDomainConflict`。

根因不是单一 CPU 热点，而是每文件仍穿越多个独立控制/持久化边界；不能通过关闭 Sync、
合并 per-entry journal/`DomainApplied`（未证明崩溃前缀）或延迟 ACK 来“修”。

**下一步 P0：并发 scalar 全文件请求的批量汇聚**

复用已经过真实测试的 K=8 create/prepare/publish batch 语义，在服务端对有界并发 scalar
请求做 opt-in 聚合；每个请求保留自己的 session/handle、lease、fence、epoch、CAS、
RF3 receipts 与最终 `durable_closed`，一个 item 的确定失败不能伪造另一个 item 的成功。
必须覆盖 cancel、queue timeout、partial prepare、unknown ACK、capability fallback，
并给出 1/8/32 writer 的前后 A/B、proposal/entry/Tx 计数和完整读回。

**随后 P1：固定成本与命令数**

先用 phase/domain 归因区分同步用户路径与异步 cleanup/release；只有证明 descriptor/plan
不依赖已 Applied 的 namespace 后，才融合 create+lease 与后续 prepare。任何跨 domain
单事务 applied 收敛都必须先给出 committed/Pending 崩溃前缀与重启重放证明。

## 4. RAID/EC 在线故障与重建期间写入

**已闭合 scoped**

- 八布局真实多进程矩阵、partial part/record EIO、sidecar v2、显式 unavailable member
  的 tolerant rebuild、rebuild × online detach × sustained write、重建中成员 EIO、
  SIGKILL 后续跑、并发降级读与恢复后逐字节读回。

**仍未闭合**

- 物理盘 EIO、短写、撕裂写、热插拔；重建长稳态吞吐；默认 degraded-write 产品策略。
- 这些需要可牺牲块设备或外部环境，不能用 Local 目录注入冒充物理资格。

**下一步**：在不写 `/data1` 的 disk2/disk4 隔离目录内，做一次有界 100k 对象级 rebuild ×
持续写矩阵，固定数据集/chunk/同步边界和独立审计；物理故障项继续标 OPEN，等待设备。

## 5. direct/session 门禁

**已闭合 scoped**：publish-before-commit × 真实 leader change × 旧 session/handle/lease
拒绝 × 新 fence × replicated deletion fence 下在线 GC 清理孤儿，且 committed mapping
读回；serving drain 与 migration hold 组合也有三进程 evidence。

**剩余不是新的本地锁问题**：生产 24h retention、跨物理机、物理掉电、动态成员后的组合
门禁。当前不能再用进程内 mutex/TTL 补一致性；先完成第 1 条 follower forwarding 与
动态成员，再复跑组合矩阵。

## 6. 执行顺序

1. **P0 写路径并发聚合**：复用现有 batch 协议，做 opt-in 服务端 coalescer；用真实
   1/8/32 writer A/B 和失败隔离测试决定是否默认化。
2. **P1 固定成本收敛**：phase/domain 归因后，只做有崩溃证明的命令/持久化收敛。
3. **HashiCorp 运维边界**：follower drain forwarding → systemd/Kubernetes/operator
   supervisor → 双人审批与审计；随后 dynamic Add/Remove voter。
4. **started-rollback**：用上一步真实 supervisor 重跑完整生命周期与 >3 成员编排。
5. **RAID/EC**：完成有界长稳态矩阵；物理 EIO/热插拔继续等设备。
6. **外部资格**：跨机、掉电、24h、正式性能只能等待真实环境，禁止用 loopback、
   SIGKILL、netns 或缩短 TTL 冒充。

## 7. 本轮 profile 留存

产物位于 `/srv/compactfs-xfs/disk4/profile-acfed92a/`（`cpu.pprof`、`mem.pprof`、
`block.pprof`、`mutex.pprof`）。数据只来自隔离的三 voter + 三棵真实 `backend.Local`
Data 树；block/mutex 样本混有 fixture 后台等待，只用于定位下一轮服务端阶段探针，
不构成吞吐或跨机结论。

