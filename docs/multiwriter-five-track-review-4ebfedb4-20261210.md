# Multi-Writer 五条线复核与执行计划（HEAD `4ebfedb4`，2026-12-10）

## 本轮新增事实

在 clean `4ebfedb4`（产品 ELF `614395c3...`）上已完成并提交三条 current-HEAD
复验，均只增加 scoped 证据，不改变生产就绪结论：

| 线 | 当前 HEAD 结果 | 记录 |
|---|---|---|
| HashiCorp 生产切换 | 四 Meta + 三 RF3 Data、approval-required、逐 Meta 审计、plan/AddVoter/RemoveServer、v2 证书轮换、leader SIGKILL、旧 token 拒绝，PASS 11.20s | `multiwriter-lifecycle-revalidation-4ebfedb4-20261210.md` |
| started-rollback 真实生命周期 | 四成员 AddVoter/冷重启、两次 coordinator SIGKILL、四 control copies、control-only term 5、quarantine、`closed`、post-closed term 6 cut 51、fence clear、读回/新写，PASS 11.06s | 同上 |
| RAID/EC 在线故障 | raid10/raid50/raid60/ec 双设备真实 dm EIO，失败 cut 保留、fail closed、清障后同 sidecar `complete`，PASS 3.11s | `array-rebuild-two-device-eio-revalidation-4ebfedb4-20261210.md` |
| direct/session 门禁 | 真实 supervisor fence/provision 换主与客户端重认证 `-count=3` 7.680s；Files/RF3 reconnect ESTALE `-count=3` 0.088s、race 1.148s | `direct-session-revalidation-4ebfedb4-20261210.md` |
| 写路径性能 | group-commit 默认关闭；clean 同 ELF 10k off c1/c8 77.845/130.398 files/s，on 250us 66.448/118.629（-14.6%/-9.0%） | `multiwriter-authority-group-commit-hints-20261210.md` |

## 仍未闭合（按影响排序）

### 1. 写路径性能：缺少当前瓶颈的定量归因

已知事实：

- 10k × 4KiB、同宿主三 Meta + 三 RF3 Data，c8 约 130 files/s；c1 约 78 files/s。
- scalar create-with-lease 仍跨多个 Authority range；每命令 journal/Apply/Sync
  与 RF3 HTTP/Data 持久化是主要固定成本。
- group commit 只合并 proposal 调度，共享 domain 会冲突；产品 A/B 为负收益，
  默认关闭。
- `RegisterNativeRange`/`RegisterNativeRangeWALSuffix` 已把
  placement→namespace 及 writerlease 尾合并为一次 journal + 一次 applied，
  但 namespace native bss 的逐命令 Sync 与 RF3 receipts 仍不可省。
- 尚未有当前 HEAD 的 CPU/阻塞 profile 把时间分到 Authority、Data、锁等待或
  HTTP/TLS；也没有证明下一个优化会正收益。

**结论**：不能继续凭猜测改协议。下一步必须先做可复现的 profile，再只改
被 profile 证明的最大项，并以 crash-prefix + 同 ELF A/B 验收。

### 2. HashiCorp 生产切换：默认切换与离线迁移演练仍缺

已 scoped 闭合：engine identity、FSM hooks、mTLS transport、四成员动态成员、
审批/审计/证书、四成员 started-rollback、systemd transient unit。
仍 OPEN：

- 生产 `server meta`/Auth 默认仍 weighted；HashiCorp engine id 未作为默认开放。
- 离线迁移 executor 与 rollback 的真实产品链路虽已有单测/部分进程测试，但
  缺少“计划 → 每成员 prepare → 全停 → 验证 → 切换 → 回滚”的生产变更级演练。
- 审批仍是进程内存储、审计仍是本地 JSONL；K8s/operator、HSM/KMS、远程审计、
  跨物理机、物理掉电、24h 均未闭合。

**结论**：可以继续做同宿主的生产切换/回滚演练和配置 fail-closed 校验，但不能
宣称默认生产可切换；跨机/掉电仍是外部阻塞。

### 3. RAID/EC 物理故障与长稳态

已 scoped 闭合：八布局功能、真实 dm 单/双设备 EIO、重建期写、100k 重建窗口
诊断、fail-closed inventory 修复。仍 OPEN：物理拔盘/热插拔、短写/撕裂写、
盘或控制器缓存掉电、跨机、24h、正式性能。

**结论**：同宿主还能补“短写/部分写”注入与长稳态 24h；物理故障只能记录为
外部阻塞，不能用 dm EIO 冒充。

### 4. direct/session

当前 HEAD 已复验 supervisor 换主、客户端重连、旧 handle/plan ESTALE、孤儿不
覆盖已提交映射、fresh 写读回。仍 OPEN：24h 持续重连/租约回收、跨机网络闪断、
生产 operator 编排。

### 5. 网络隔离与多数派

已有同宿主 netns/iptables（含非对称分区）真实三进程证据。仍 OPEN：跨物理机、
长分区、部分分区下的动态成员变更、24h。

## 执行计划（下一步顺序）

### P1：写路径 profile 与一个可证明的优化（进行中）

1. 在 clean HEAD 上跑 1k/10k writepath c8，开启 Meta/Data pprof；采集至少
   30s CPU profile，并记录 `/proc` CPU、stage 时延、proposals/entries/meta-syncs。
2. 把时间归因到：Authority bbolt journal/applied、Raft fsync、namespace native
   bss Sync、writerlease、placement、Data RF3 HTTP/fsync、锁等待。
3. 只选一个最大项实现；必须带 crash-prefix 测试（SIGKILL 在 journal 前后、
   native Sync 前后、applied 前后），不得关闭 Sync/RF3/Lease/CAS。
4. 用同一 ELF、同一矩阵做 off/on 或 before/after 配对；负收益就回退默认，
   记录负结果。
5. 验收：0 失败、全量读回、RF3 三方一致、崩溃前缀可重放；性能只声明实测
   同宿主 scoped，不当正式资格。

### P2：HashiCorp 生产切换/回滚演练

1. 对 `server migration-authority prepare|rollback` 做真实多成员、失败注入
   （prepare 中途停止、重复 prepare、错误 digest、回滚后重启）的进程级演练。
2. 增加生产配置校验：默认 weighted 与显式 HashiCorp 的 engine id、成员计划、
   证书 pin、审批/审计开关必须 fail closed；不改变默认。
3. 用四 Meta + 三 RF3 Data 产品 ELF 跑一次“同宿主切换 → started-rollback →
   回滚到 weighted → 读回”的完整编排，仍标注同宿主。
4. 记录默认切换仍 OPEN，直到跨机/掉电/24h 与 operator 编排具备。

### P3：RAID/EC 短写/部分写与 24h 长稳态

1. 在 `backend.Local` 与 dm 成员上注入短写/部分写/ENOSPC，验证 commit record
   与 payload 不会发布半对象；失败必须 fail closed 并可 resume。
2. 在 disk4 隔离目录跑有界 24h 重建期持续写（不超过 100 万对象），记录
   wall、repaired、Failed、读回；不写 /data1。
3. 物理故障/跨机/掉电保持 OPEN。

### P4：direct/session 24h 与网络闪断

1. 复用现有 supervisor/reconnect fixture，注入周期性控制连接断开、租约过期、
   旧 handle 重试，持续 24h（或明确缩短的 scoped 窗口）。
2. 断言旧 mapping 永不复活、孤儿不覆盖已提交映射、fresh 写读回。
3. 跨机仍 OPEN。

### P5：网络分区扩展

1. 在现有 netns/iptables 三进程门禁上增加长分区、部分分区与成员变更组合。
2. 跨机/物理掉电仍 OPEN。

## 外部阻塞（不可用模拟替代）

- 跨物理机网络、物理掉电、物理 RAID/EC 拔盘/热插拔/缓存掉电。
- 生产 K8s/operator、HSM/KMS、远程防篡改审计。
- 正式性能资格与 24h 生产 soak。

这些项只能记录为 OPEN；任何同宿主 loopback、SIGKILL、dm EIO、netns 或缩短
TTL 的结果都不能升级为上述资格。
