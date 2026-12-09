# Multi-Writer 五条线复核与执行计划（HEAD `156a34a0`，2026-12-09）

本文件只做当前事实复核和下一步拆分，不新增 PASS。复核起点：`/root/compactfs` 工作树干净，
HEAD 为 `156a34a0aecc3fb25e373924b024232f29d69c5f`，tree 为
`cf749f856a559b21e84f5a2d0b5fc37248b5a81c`；`/root/compactfs-authority-engine2`
保持只读，停在 `7dd4e39d`，其早期 HashiCorp runtime 已由主树后续实现覆盖，不 cherry-pick。

## 1. 相对上一轮已经推进的事实

- HashiCorp 生产边界：engine identity/FSM/mTLS/peer pin、真实三进程选主、leader SIGKILL、
  重启追平、真实源 capture→conversion→seed→serving 均已有同宿主进程证据；serving drain
  已支持 server 端 follower forwarding、systemd transient unit 和真实 CLI。
- HashiCorp 动态成员：版本化 membership plan、在线 plan 安装、mTLS pin 更新、AddVoter /
  RemoveServer、迁移目标四成员冷重启和四成员 started-rollback 已通过同宿主真实进程门禁。
- HashiCorp 运维门禁：双人审批、Meta 高风险 admin 审计、运行时证书轮换分别有真实进程
  生命周期；但这些能力尚未在同一条 started-rollback / 生产 supervisor 链中组合。
- started-rollback：三成员完整生命周期、四成员 migrated target、多个 SIGKILL 恢复窗口、
  控制副本、control-only、quarantine、End→`closed`、post-closed 重启写读均已闭合 scoped。
- 写路径：产品多进程 K=8 deferred-grant A/B 已有 1k/1 writer 结果（K=8 中位
  228.03→255.22 files/s，scalar 持平）；冷 slot placement prime、并发 prepared-create、
  deferred generation grants 和 v4 batch release 都已接线。
- RAID/EC：八布局、partial part/record、sidecar v2、tolerant rebuild、重建窗口持续写、
  rebuild SIGKILL、真实 dm 内核 EIO（含双成员四布局）均已闭合 scoped；100k rebuild 矩阵
  已有一轮同宿主结果。
- direct/session：publish-before-commit × 真实 leader change × 旧 session/handle/lease 拒绝、
  replicated deletion fence 下在线 GC 清理孤儿、动态成员后的 fencing 均已有同宿主进程证据。

## 2. 仍然 OPEN 的硬缺口

### 2.1 HashiCorp Authority 生产切换

1. 双人审批、审计、证书轮换、systemd supervisor 和 started-rollback 仍是分开的测试链；
   还没有一条“外部 supervisor 驱动 + 审批/审计 + 迁移回滚”的组合演练。
2. 审批 token 是每进程内存状态；节点换主或重启后旧 token 必须失败并重新审批，当前缺少
   真实进程的显式负例（不能把它说成分布式双控）。
3. Kubernetes/operator、HSM/KMS、远程不可抵赖审计不属于本仓库代码可单独闭合项；跨物理机、
   物理掉电、生产 24h retention 和正式性能仍是外部阻塞。

### 2.2 started-rollback 真实生命周期

1. 完整同宿主生命周期已经闭合，但进程生命周期仍由测试 fixture 自己持有；还没有把
   started-rollback 的全链放到真实 systemd transient unit 下，并由外部 supervisor 执行
   stop/kill/restart。
2. 四成员已经覆盖；任意 >4 成员、动态移除后的 started-rollback 编排仍未验证。
3. 跨物理机、物理掉电和正式性能不能由 loopback/SIGKILL 代替。

### 2.3 写路径性能

1. 正在运行的 old/current 2×(1k/10k) 是当前上限下可合法声明的矩阵；3×(1k/10k) 的
   保守下限已超过每矩阵 1,000,000 文件/操作记录，100k/3 轮仍未闭合。
2. K=8 产品多进程只有 1k/1 writer 的三对轮次；10k、8/32 writer、尾延迟和 Data 容量边界
   仍需独立矩阵，不能把 1k 结果外推。
3. scalar 每文件仍穿越多个独立控制/持久化边界；group commit 因共享 domain 与
   `mutationMu` 仍无净收益证据，禁止关闭 Sync 或合并未证明崩溃前缀的持久化边界。

### 2.4 RAID/EC 在线故障与重建期间写入

1. 物理盘 EIO、短写、撕裂写、热插拔、控制器/盘缓存掉电需要可牺牲设备，当前全部 OPEN。
2. 100k 对象级 rebuild × 持续写仍是单轮同宿主诊断，不是独立审计或正式性能。
3. degraded-write 产品语义仍默认 fail closed；不能把测试注入当物理故障资格。

### 2.5 direct/session 门禁

1. 旧 session/handle/lease 的 fail-closed 已有真实换主证据；完整客户端“收到 ESTALE 后
   重连并确认旧 mapping 不存在”的产品级断言仍可补强。
2. 生产 24h retention、跨物理机、物理掉电和动态成员后的长期组合仍 OPEN。
3. 不能再用进程内 mutex/TTL 补一致性；剩余项必须依赖 durable lease、generation 和
   replicated fence。

## 3. 本轮执行顺序

1. **先完成正在运行的 old/current 2×2 独立验证**，把 verifier 结果、种子/二进制/报告 SHA
   和“不是 3 轮/100k/正式性能”的边界写清楚；不重跑超限矩阵。
2. **HashiCorp 审批换主负例**：真实进程先在一个 leader 上完成双人审批拿到 token，SIGKILL
   该 leader 后把旧 token 发给 replacement，要求明确拒绝且不触达 Authority；随后在
   replacement 上重新审批并完成同一 mutation。只证明 fail-closed，不宣称分布式双控。
3. **started-rollback × 真实 systemd supervisor**：复用现有 external supervisor/systemd
   helper，把四成员 migrated started-rollback 的 Meta/Data 生命周期交给 systemd transient
   unit；覆盖 target stop、control-only、quarantine、End 和 post-closed 写读。仍是同宿主，
   不是 K8s/operator、跨机或掉电。
4. **写路径独立矩阵**：在 formal 2×2 完成后，跑 K=8 产品多进程 10k/1 writer 及 8 writer
   的独立配对轮次，记录 proposals/entries/meta-syncs、p50/p99、0 失败和全量读回；不把
   结果升级为 100k/1M 或正式性能。
5. **RAID/EC 有界长稳态**：仅在 disk2/disk4 隔离目录做 100k 级 rebuild × 持续写与独立
   读回审计；物理设备项继续等外部资源。
6. **direct/session 客户端级断言**：补旧 writer 收到 ESTALE 后重连、旧 mapping 不复活、
   孤儿不覆盖已提交映射的产品客户端用例；24h retention 继续保持 OPEN。

## 4. 明确不可用的替代

- 不能用 loopback、netns、SIGKILL、缩短 TTL 冒充跨物理机或物理掉电。
- 不能用测试自有 supervisor 冒充 Kubernetes/operator；systemd 也只是同宿主外部 supervisor。
- 不能为了吞吐关闭 Sync、RF3、Lease/Fencing、CAS 或删除 crash/replay 测试。
- 不能把 1k/10k 结果外推为 100k/1M、32 writer 尾延迟或正式性能。
- `/data1` 上的 datanext、tiered-vgpu、media-gateway、jcache* 是活负载；本计划不触碰，
  不停止服务、不删除内容。

