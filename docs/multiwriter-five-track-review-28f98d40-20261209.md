# Multi-Writer 五条线复核与执行计划（HEAD `28f98d40`，2026-12-09）

本文件只对齐源码、提交与实测，不新增 PASS。复核开始时 `/root/compactfs` 工作树干净，
HEAD 为 `28f98d40`；测试基线通过。

## 相对上一轮 `acfed92a` 的推进

- serving drain 的 server 端 follower forwarding 已接线并通过真实三进程生命周期
  （`239e13f2`）；CLI 的 leader discovery 仍保留。
- 写路径多父目录 prepared create batch 已贯通 core/meta/files，32 writer × 32 parent
  同宿主 A/B 约 2.3x，并明确只适用于多目录低并发形状（`7c2aa300`、`5cebb36a`、`12c0b282`）。
- RAID/EC 在真实 device-mapper `error` 表下注入内核 EIO，覆盖重建期写入、失败持久化、
  恢复续跑与全量读回（`28f98d40`）；这是真实内核错误，不是物理盘热插拔。
- 此前已闭合的 replicated deletion fence、online GC 孤儿清理、started-rollback 全链、
  HashiCorp engine identity/FSM/mTLS/真实三进程选主与 SIGKILL 均继续有效。

## 仍未闭合

### 1. HashiCorp Authority 生产切换

- **动态成员变更仍未实现**：`utils/hashicorpraft/binding.go` 的
  `staticConfigurationLogStore` 会拒绝任何非静态成员 configuration log；
  `Member` 注释也明确动态成员不在当前范围。生产替换/摘除 voter 仍只能停集群改配置，
  没有 `AddVoter`/`RemoveServer`、成员 manifest、pin 更新、目标集校验或移除后的
  capability barrier。
- 生产 supervisor/operator（systemd/Kubernetes/operator、双人审批、凭据轮换、审计）
  仍不在仓库内；现有 external supervisor 是测试自有 helper。
- 跨物理机、物理掉电、生产 24h retention、正式性能资格仍为外部阻塞。

### 2. started-rollback 真实生命周期

- 同宿主真实产品 ELF 的
  `prepare → owner_drained → target_stopped + proof → control copies → control-only →
  quarantine → End → closed` 已闭合，包含多边界 SIGKILL 恢复。
- 仍缺生产 supervisor 驱动的组合演练、>3 成员编排、动态移除；跨机与掉电外部阻塞。

### 3. 写路径性能

- 最新归因仍是单文件约 3 个 proposal、5 个命令、8 个 Authority Tx、3 次 meta sync；
  K=8 批次已把 proposal 摊薄，但 per-command journal/`DomainApplied` 与
  `Namespace.mutationMu` 仍限制固定成本。
- 多父目录 coalescing 只在多目录、低并发形状有收益；1/8/32 writer 单父目录的
  产品多进程 direct profile、32-parent 产品矩阵、100k 仍未闭合。
- 跨 writer group commit 已有内核但同 domain 会确定拒绝；在证明 committed/Pending
  崩溃前缀前，不能把多条命令 applied 合并为一个事务，也不能关闭 Sync 换吞吐。

### 4. RAID/EC 在线故障与重建期间写入

- 八布局、partial part/record、sidecar v2、tolerant rebuild、rebuild-window 读写、
  成员丢失、真实 dm EIO 重建期写入均已闭合 scoped。
- 仍缺有界 100k 对象级 rebuild × 持续写独立审计；物理热插拔、短写、撕裂写、
  整盘长稳态吞吐与 degraded-write 产品策略仍 OPEN，需要可牺牲设备。

### 5. direct/session 门禁

- publish-before-commit × 真实 leader change × replicated deletion fence 下在线 GC
  已闭合 scoped。
- 剩余是动态成员后的组合门禁、生产 24h retention、跨机与掉电；不能用 TTL 或
  进程内锁替代共识。

## 执行顺序（本轮）

1. **HashiCorp 计划内成员变更（P0）**：先实现版本化 membership plan、engine 侧
   `AddVoter`/`RemoveServer`、join-without-bootstrap 与目标集校验；再做真实三进程
   add/remove + SIGKILL 演练。任何配置日志必须仍由 Raft 提交，不能用本地文件冒充。
2. **生产 supervisor drain 组合**：在真实产品进程上把 quiesce→drain backend→停止受理
   →可停止证明串成产品可调用的停止编排，并复跑 started-rollback。
3. **写路径固定成本**：先做多进程 direct profile 的 fused/off 与 1/8/32 writer 配对
   A/B，再决定是否推进同 domain group commit；保留所有 crash 测试。
4. **RAID/EC 100k 有界矩阵**：固定数据集、chunk、Sync 边界与独立 auditor；物理故障
   继续标 OPEN。
5. **外部资格**：跨机、掉电、24h、正式性能只记录真实阻塞，不用 loopback/netns/
   SIGKILL/缩短 TTL 冒充。

