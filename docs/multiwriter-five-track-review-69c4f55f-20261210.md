# Multi-Writer 五条线复审与下一步（HEAD `69c4f55f`，2026-12-10）

本记录只复审当前源码、测试与已有证据，不新增生产资格。仓库 HEAD 为
`69c4f55f`，工作树在本轮开始时干净。事实以源码、`go.mod`、git 和实测为准；
任何命中本机 loopback、注入 EIO 或 SIGKILL 的结果都不等于跨物理机、物理掉电
或正式性能。

## 0. 本轮新增

- `7bca95c9`：记录 `lockContext` 固定 1ms 轮询 A/B 为负结果并回退。
- `69c4f55f`：RAID/EC short-source × ENOSPC 七布局 fail-closed 测试；生产代码未改，
  现有路径已满足契约。
- 未提交实验（已回退）：legacy direct 在 `Server.mu` 下等待 `f.mu` 改为
  `TryLock` + 释放状态锁重试。10k×c8 两组交替 wall 77.547→77.863s（+0.41%）、
  p99 89,888→91,686µs；0 失败、RF3 20,000 对象关联。中立偏负，候选完全回退。
  见 `writepath-legacy-direct-file-wait-ab-69c4f55f-20261210.md`。

## 1. 写路径性能

现状：

- 10k×4KiB c8 的 current-HEAD wall 约 77.5–78.9s，p50 48.65ms，p99 约 90ms，
  `files/s` 约 126–129；8 个独立 SDK 进程。
- CPU profile（`4ebfedb4`）：Meta leader `raft.applyCommitted` 24.6%、
  `authority.applyWeightedBatch` 23.2%、`bbolt.Update` 24.8%、
  `Tx.Commit` 21.3%（`fdatasync` 14.4%）、两个 native range/WAL suffix 合计
  18.3%、Raft `persistStateLocked` 7.2%；Data 仅约 0.2 核。每个 whole-file
  请求跨两个 range，每个 range 两次 Authority bbolt 事务，共 4 次本地提交。
- `--authority-deferred-native-wal` 已实现且默认关闭；同 ELF A/B 仅约 1.17%
  wall 中位改善，接近噪声，不能作为默认收益。
- `lockContext` 自适应轮询：负结果，已回退。
- legacy direct 文件锁等待移出 `Server.mu`：中立偏负，已回退。

判断：mutex/block delay 不是当前 wall 的直接上限；按 profile，最可信的结构性
成本是每文件固定的 Authority/Raft 持久化次数与有序 range 数。继续调锁粒度或
轮询不会产生数量级收益。

下一步（按顺序）：

1. 先做一次“路径归属”验证：在当前产品 ELF 上确认 10k×c8 的每个文件实际经过
   哪些 RPC/range、`deferred_native_wal` 是否覆盖该 lane、每个 range 的
   Raft persist / bbolt commit / native Sync 次数。若 O1 未覆盖该 lane，这是
   一个可修复的实现缺陷，而不是性能噪声。
2. 只在证据显示固定持久化次数可安全合并时，设计协议融合：目标是把每文件
   两个有序 range 的“确认边界”合并，而不是关闭 Sync 或减少 RF3/Lease/CAS。
   任何设计都必须带 SIGKILL 前缀、冷重放、旧/新 mapping 不复活、session/
   lease/fence 竞态测试。
3. 验收必须同 ELF、fresh 三 Meta + 三 RF3 Data、10k c1/c8 至少两轮交替；
   负收益回退并记录。100k/1M、32+ writer 尾延迟与正式性能仍 OPEN。

## 2. HashiCorp Authority 生产切换

现状：

- `--consensus-engine hashicorp-raft` 已是产品 CLI/TOML 可选项；engine identity、
  FSM hooks、mTLS transport、成员 plan/AddVoter/RemoveServer、approval、audit、
  certificate rotation、snapshot/restore 均有 scoped 证据。
- 真实多进程：三/四 Meta + 三 RF3 Data、leader SIGKILL、replacement、drain、
  stale-token 拒绝、四成员 started-rollback（含 systemd 单元）已通过。
- 生产默认仍是 weighted；没有把“默认切换”作为已完成项。
- 尚缺：真实迁移到 HashiCorp 服务后执行 started-rollback 再回到 weighted 的
  单一组合；process 级 prepare 中断/错误 digest/重复 prepare 的失败注入；跨机、
  物理掉电、K8s/operator、HSM/KMS、远程审计。

下一步：

1. 在现有 `migration-authority prepare|rollback` 进程测试上补：prepare 重复调用
   同一 destination 返回相同 manifest 且 destination 字节不变；对
   prepared `authority.db` 做错误 digest/截断后 rollback 必须 fail closed 且
   不 quarantine 未验证目录；在 staging 目录预置冲突后 prepare 必须保留
   destination/源库。
2. 组合真实迁移→HashiCorp 三进程服务→started-rollback→weighted 重启读回。
   该组合必须是产品 ELF 多进程，不用进程内 transport 冒充。
3. 默认切换保持 OPEN，直到上述组合、生产 supervisor、跨机或明确的部署边界
   有可复现证据；不得用同宿主结论替代。

## 3. started-rollback 真实生命周期

现状：

- 四成员 migrated AddVoter、冷重启、两次 coordinator SIGKILL、四份 control、
  quarantine、`closed`、post-closed term/cut、fence clear、读回与新写已通过；
  systemd 组合也已通过。
- 生产 operator 组合（统一 drain、审批/审计/证书/rollback 编排）与 >4 成员
  仍未闭合。

下一步：

- 与第 2 节的迁移组合共用一次真实进程演练；新增 rollback 各阶段的进程重启
  与 SIGKILL 窗口，断言 control 副本、checkpoint、quarantine 和源库不变。
- 仍为同宿主；跨机/掉电/24h 不冒充。

## 4. RAID/EC 在线故障

现状：

- 两设备真实 dm EIO、重建期写入、四布局失败封闭与恢复后收敛已有 scoped 证据。
- 本轮新增七布局 short-source × ENOSPC：短源在 spool 阶段拒绝；part 或主
  record 返回 ENOSPC 时无可见 commit，清障后同 key 收敛并重开一致。
- 仍 OPEN：物理满盘/热插拔、撕裂写/缓存掉电、物理设备故障、24h 长稳态与
  正式性能。

下一步：

- 若宿主机有可控的 loop+dm 空间限制，做真实 ENOSPC（而非仅注入）与重建期
  写满的 fail-closed；再做短写/撕裂写的块层注入。不得把 dm 注入当物理故障。

## 5. direct/session 门禁

现状：

- supervisor 换主/客户端重连、旧 handle/plan ESTALE、孤儿不覆盖已提交 mapping、
  fresh 写读回、真实 fence/provision 阻塞与 `AuthEpoch` 持久化均有 scoped 证据。
- 仍 OPEN：24h 持续重连/租约回收、跨机网络闪断、生产 operator。

下一步：

- 先做有界（例如 2–4h）的真实多进程重连/租约抖动，记录回收边界与无孤儿；
  24h 与跨机仍作为外部阻塞保留。

## 6. 网络隔离与多数派

现状：

- netns/iptables 同宿主真实多进程部分分区门禁已存在；leader 隔离、旧 leader
  恢复、双主拒绝有 scoped 证据。
- 仍 OPEN：跨物理机、长分区/部分分区、成员变更组合、24h。

下一步：

- 扩展现有 netns 门禁到“分区期间成员变更/恢复后 catch-up”和更长窗口；
  跨物理机仍是外部阻塞。

## 7. 明确不作为完成项

- 本机 loopback、单进程假 transport、SIGKILL、dm EIO、netns、缩短 TTL 都不
  等于跨机、物理掉电或正式性能。
- 默认 weighted/HashiCorp 切换、生产 operator、K8s、HSM/KMS、远程审计、
  物理 RAID/EC、24h、1M 正式资格在未取得对应证据前保持 OPEN。
- `/data1` 的活负载未被停止或清理；本轮所有数据都在
  `/srv/compactfs-xfs/disk4` 隔离目录。

