# Multi-Writer 五条线现状与下一步（2026-12-09，HEAD `88730398`）

本文件只做证据对齐与排序，不新增 PASS。事实以源码、提交和已入仓记录为准。

## 1. HashiCorp 生产切换

**已接线并有真实同宿主三进程证据**

- `--consensus-engine=hashicorp-raft` 打开 engine identity/FSM/mTLS/peer pin；真实
  三进程选主、leader SIGKILL、旧 writer 拒绝、成员重启/追平、静态成员集不一致
  拒绝、started-target legacy rollback 拒绝（含产品 CLI）均已在 `cmd/server` 与
  `fs/cluster/authority` 测试覆盖。
- 真实源 capture→conversion→seed→三进程 serving→pre-cut 读回→post-cut 写→
  leader kill 链已闭合（同宿主，非跨机）。

**仍是 OPEN 的硬缺口**

- **Replicated deletion fencing / online GC**：`--maintenance-gc=true` 会让每个
  Meta 以 `Raft online GC requires replicated deletion fencing` 退出；不加 flag 时
  `server maintain gc` 返回 403。GC 的 publication freeze 只在执行 GC 的进程内，
  分区中的其他 Meta 仍可发布，所以不能用进程内 mutex/TTL 冒充。
- 动态成员变更（真实增删成员，而非仅拒绝成员集不一致）。
- 生产 supervisor/operator drain（外部停机编排，不是 fixture 自己 stop 进程）。
- 跨物理机、物理掉电、生产 24h retention、正式性能资格。

**下一步（按依赖）**

1. 设计并实现 GC fence domain：`begin(freeze epoch, min age)` 与 `end` 作为
   复制日志命令，所有 writer 在 Publish/Commit 前校验同一 epoch；复用现有
   migration fence 的“所有进程可见”语义，禁止本地锁/TTL 替代。
2. 在该 fence 下把 `Store.GC` 接到真实三进程 leader change 时间线（此时
   `direct/session` 的 crash helper 已就绪）。
3. 动态成员：先补“计划内 add/remove voter + mTLS pin/manifest 同步 + 目标集
   校验”的真实进程测试，再谈跨机。

## 2. started-rollback 真实生命周期

**已闭合（同宿主）**：真实三进程 target 的完整 target-stop→proof→control copies→
quarantine→control-only→End→`closed`，包含 coordinator 在 `owner_drained`、
部分 stopped marker、inventory/proof 前后多次 SIGKILL 的恢复；成员重启/重入与
2 成员 runtime set 拒绝；legacy rollback 对所有已启动成员 fail closed 且产品 CLI
在 rename 前拒绝。

**仍是 OPEN**：生产 supervisor drain、真实增删成员（>3 成员编排）、跨机、掉电。

**下一步**：把 operator drain 做成产品命令（quiesce→drain backend→停止受理→
暴露可停止证明），由真实外部 supervisor 调用；fixture 的 owned-process stop
不能替代。

## 3. 写路径性能

**本轮新增归因**（`88730398`，同宿主三 voter + 三真实 Local，16x ×2）

| lane | proposals/file | commands/file | Authority Tx/file | Raft Tx/file | files/s | ms/file |
|---|---|---|---|---|---|---|
| scalar | 3.062 | 5.062 | 8.062 | 6.062 | 67.9–72.0 | 13.9–14.7 |
| K=8 | 0.383 | 2.383 | 2.758 | 0.758 | 190.3–196.4 | 5.09–5.26 |

- 批次已把 19 个命令合并成约 3 个 proposal，但 Authority 的 journal/`DomainApplied`
  按命令持久化（这是 native domain 的 durability edge），所以 Authority 事务只
  摊薄 ~2.9x，而不是 ~8x。
- 单文件仍有 3 个 proposal、5 个命令、8 个 Authority 事务、3 次 meta sync 与
  RF3 上传；这是当前 70 files/s 量级的构成，不是单一 bug。

**下一步**

1. 证明 descriptor/plan 不依赖已 Applied 的 namespace 后，把 scalar 的
   create+lease 与 begin+prepare 并入同一有序范围，减少 1 proposal / 2 命令。
2. 跨 writer proposal group commit：caller 仍等待自己的 entry 提交并 Apply 后
   才确认；不得用 ack 延迟或关 Sync 换吞吐。
3. 任何“一个 bbolt Tx 写多条 applied”都要先证明 committed/Pending 崩溃前缀
   语义；当前不删相关 crash 测试。

历史 1M 文件资格仍是 `709218d` 的 seed 429.873 files/s、lookup 3,559.473 ops/s、
stat 1,761.788 ops/s、list 72,250 entries/s，0 失败；本轮不重跑、不改写。

## 4. RAID/EC 在线故障与重建期间写入

**已闭合 scoped**：当前 HEAD 八布局（raid0/1/5/6/10/50/60/ec）真实多进程验收；
partial part EIO；partial record 收敛；rebuild sidecar v2；显式不可用成员 tolerant
rebuild；rebuild 窗口持续写与并发降级读；成员在 rebuild 中丢失后 fail closed 并可
恢复；rebuild SIGKILL 后 owner marker 阻塞、显式 remove 后续跑。

**仍是 OPEN**：物理盘 EIO/短写/撕裂写/热插拔、整盘重建长稳态吞吐、degraded write
产品语义（默认仍拒绝）、跨机。

**下一步**：申请一台/一块可牺牲的测试设备做物理 EIO/hot-swap；在此之前只能用
引擎边界注入并明确标注，不能称为物理资格。

## 5. direct/session 门禁

**本轮闭合**（`9408b895`）：真实子进程 publish-before-commit + `SIGKILL` × 真实
veth 隔离换主 × 旧 session/handle/lease 拒绝（`EBADF`/`ESTALE`）× 同范围新 fence
（2→3）× 孤儿 RF3 object/descriptor 在三份 Data 根保留且不覆盖已提交映射。

**仍是 OPEN**：在线孤儿 GC（被第 1 条的 replicated deletion fence 阻塞）、生产
24h retention、跨机、掉电。离线 `Store.GC` 的 placement/object/descriptor 清理
已有单实例真实证据。

## 外部阻塞（不可用模拟冒充）

- 跨物理机：需要第二台主机与真实网络。
- 物理掉电：需要可断电测试机/电源控制。
- 物理 RAID/EC 故障：需要可牺牲设备。
- 生产 24h retention：需要真实时间窗口与容量计划。
- 正式性能资格：需要与生产拓扑一致的跨机环境。

## 建议顺序

1. replicated deletion fencing + online GC（同时解锁第 1、5 条）。
2. 写路径：create+lease+begin+prepare 融合 → 跨 writer group commit。
3. operator drain 产品化 + 动态成员。
4. 物理 RAID/EC 设备测试（有设备后）。
5. 外部环境资格（跨机/掉电/24h/正式性能）。
