# Multi-Writer 五线复核与计划（HEAD e8cfcf52，2026-12-09）

本文只复核现状、排序和下一步，不新增运行时 PASS。事实依据是 `git log`、源码、
现有测试、验收矩阵和交接笔记。复核起点为 `6096181f`，当前 HEAD 在其上增加两个
独立提交。

## 1. 自 6096181f 以来新增闭合

1. `668cc5c0`：RAID/EC rebuild sidecar v2 格式。`unavailable_members` /
   `pending_repairs` 持久化，v1 可读且续跑迁移，v1 携带 v2 字段和旧版本发布拒绝；
   `cmd/array` SIGKILL 游标测试修正为显式接受 v1/v2。
2. `e8cfcf52`：显式不可用成员的 tolerant rebuild。只跳过真实且声明的成员；
   未知 ID、RAID0、全成员不可用先拒绝；未声明错误仍 fail closed；pending 在
   cursor 前重访并收敛，tombstone 同样处理；产品 CLI 增加可重复
   `--unavailable-member`。

验证：focused backend 0.319s、backend 12.522s、cmd/array 2.293s、focused race
1.331s；真实 RAID5 CLI 首次 complete/pending=9，重跑 pending=0。
全仓 `go test ./...`、`go vet ./...`、纯 Go build 均通过。

## 2. HashiCorp Authority 生产切换

已闭合的同宿主真实进程链：

- capture → conversion receipt → seed → first-start → activation → serving；
- pre-cut 读回、post-cut 写、serving leader SIGKILL、替换 leader fence 旧 token、
  旧 session/handle 拒绝、被杀成员重启追平；
- 三成员 started target 的成员重启/重入、静态成员集减少启动拒绝；
- 产品 CLI started root-set rollback 在 quarantine 前 fail closed，durable 字节不变。

仍 OPEN：

- **生产 supervisor/operator drain**，当前是 fixture 自有进程停止；
- 动态成员变更/真实 removal API；
- 跨物理机、物理掉电、长稳态与正式性能。

这不是 engine identity、FSM hook 或 mTLS transport 的未接线问题；这些已在源码和
真实三进程目标中存在。剩余是生产运维入口和物理/跨机资格。

## 3. started-rollback 真实生命周期

已闭合同宿主产品链：

```text
prepare → owner_drained
target-stop RPC ×3 → target_stopped + proof
control copies → three control-only Meta → one leader
proof-bound quarantine → End → hold_ended → closed
```

并覆盖 coordinator 部分/全部 marker 崩溃、同根重启 fenced quorum 后 authenticated
End、legacy 与产品 CLI 对 started 三成员 rollback 的拒绝。

仍 OPEN：

- 四节点/多成员多次故障与 split-brain 组合；
- 生产 operator drain、跨物理机、物理掉电；
- 正式性能。

“成员重启后的 End 语义”已有同根重启 fenced quorum + End 证据；没有新的
代码级 started-rollback 缺口排在本轮前面。

## 4. 写路径性能

`6096181f` 的归因仍是当前依据（这批 RAID/EC 提交未改写路径）：

| lane | ns/file | files/s | Authority Tx/file | Raft Tx/file | placement Tx/file |
| --- | ---: | ---: | ---: | ---: | ---: |
| scalar 中位 | 13.95 ms | 71.51 | 8.031 | 6.031 | 1.031 |
| K=8 中位 | 5.01 ms | 199.4 | 2.758 | 0.762 | 1.004 |

Raft 已基本摊薄；Authority 仍约 22 个事务/8 文件组；placement 每文件约一个，
没有摊薄。`direct.begin_prepare_batch` 目前只是已有 scalar admission 的有界
transport fusion，并明确不合并 lease/placement/native 写。下一优化必须设计
**批量 lease/placement prepare 协议**，同时保持：

- 每文件独立 lease、fence、epoch、CAS 与过期语义；
- publish-before-commit 崩溃时每项的确定/不确定结果；
- RF3 确认边界、Sync 和 namespace/placement 原子提交；
- 未声明失败仍 fail closed，不以关闭 Sync 或放宽 RF3 换吞吐。

在协议设计完成前不改确认路径。该线下一个可执行产物是协议设计 + 可回退的实现
分支/测试，不是直接合入一个放宽语义的“批量提交”。

## 5. direct/session 门禁

已分别闭合：

- 真实三 Meta Raft 换主后旧 token `EBADF`/`ESTALE`、replacement writer 在旧
  expiry 前取得同一范围；
- publish-before-commit 子进程 SIGKILL → replacement instance → exact lease
  rejection → 短测试 TTL → 真实 `Store.GC` 清 orphan placement/3 objects/
  descriptor；
- 物理 orphan sweep 和三成员 orphan 清理。

仍未闭合的是**同一条组合时间线**：

```text
真实三 Meta Raft leader change
  × publish-before-commit 子进程崩溃
  × 受控测试 TTL
  × 真实 Store.GC
```

现有 HashiCorp 真实进程换主测试已覆盖前半段，但没有短 TTL GC；现有 crash+GC
测试是 replacement instance，不是 Raft 换主。下一步应复用真实三 Meta fixture，
为测试进程显式注入短 retention/GC 配置，并验证替换 leader 在 fence 旧 writer
后确实 GC 掉未提交 orphan；生产 24h retention 不得缩短为默认。

## 6. RAID/EC 在线故障

已闭合（同宿主真实 Local/产品 CLI）：

- 在线替换、后台 rebuild、rebuild 期间并发读/写、成员再失、partial part/record
  EIO、并发降级读；
- 显式 unavailable member 的 tolerant rebuild、pending 持久化、成员恢复后收敛、
  tombstone 收敛。

仍 OPEN：

- 物理热插拔/EIO/short/torn write；
- 多成员同时不可用且超过当前声明策略的组合；
- rebuild 期间的持续写吞吐与长稳态；
- 跨物理机、物理掉电、正式性能。

默认 degraded write 仍拒绝；tolerant rebuild 只跳过声明成员，不等于开放降级写。

验收矩阵 row 12 已同步标记：旧八布局矩阵绑定 `9c9b16d`，而 `668cc5c0`/`e8cfcf52`
改动了 `fs/backend/array.go`、`array_rebuild.go` 与 `cmd/array`，因此旧矩阵不再
绑定当前 HEAD；在重跑八布局前不能沿用“当前 HEAD 八布局真实”的资格。

## 7. 执行顺序

1. **direct/session 组合时间线**：真实三 Meta 换主 × publish-crash × 测试 TTL ×
   真实 `Store.GC`。需要先做测试专用短 retention 注入，独立提交，不改生产默认。
2. **批量 prepare 协议设计**：给出每条路径的 lease/placement/namespace 事务合并、
   崩溃结果和回退方案；只有不削弱确认边界才实现，并重跑 8/32-writer 归因。
3. **RAID/EC 物理/持续故障**：真实块设备 EIO/热插拔、rebuild 期间持续写和长稳态。
4. **生产切换/started-rollback 外部项**：supervisor drain、动态成员、四节点以上、
   跨机、掉电、24h retention、正式性能。

## 8. 不可伪造边界

同宿主 loopback、netns/veth/iptables、子进程 SIGKILL、dm-error 和缩短 TTL 都是
真实机制，但不是跨物理机、物理掉电、热插拔或生产 24h 保留期资格；正式性能必须
绑定 commit/二进制并独立审计。`/data1` 活负载不停止、不删除。

