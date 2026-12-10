# Multi-Writer 五条线复审与执行计划（HEAD `477a2c2b`，2026-12-10）

本记录在干净即可提交的 `477a2c2b` 上复审用户点名的五条线，只依据当前源码、
`go.mod`、git 历史与本目录下的真实测试记录。它是执行计划，不新增生产资格。
同宿主 loopback、netns/veth/iptables、SIGKILL、dm EIO 与缩短 TTL 的结果都不等于
跨物理机、物理掉电、24h 保留或正式性能。

## 1. 已闭合的 scoped 事实

| 线 | 当前事实 |
|---|---|
| HashiCorp Authority | engine identity、FSM、mTLS、membership plan/AddVoter/RemoveServer、审批、本地审计、v2 证书轮换、系统 supervisor、分区期间成员变更均有真实多进程 scoped 证据。生产默认仍是 `weighted-raft`，`hashicorp-raft` 必须显式 opt-in。 |
| started-rollback | 四成员 migrated target 的 target-stop/proof、control copy、control-only 选主、quarantine、End `closed`、post-closed 读写，以及 `migration→HashiCorp→started-rollback→reverse→weighted` 单一组合已 PASS。原 weighted source 保持 stopped/fenced，不能隐式恢复。 |
| 写路径 | 真实产品 10k×4 KiB c8 约 77–79 s；profile 归因到每文件四个有序 Authority/Raft 持久边界与 native Sync。file pin、锁轮询与若干局部候选因负收益或协议降级全部回退。 |
| RAID/EC | 八种布局；真实 loop+dm+ext4 单/双成员 EIO、重建期持续写、ENOSPC、dm-flakey、100k 并行重建和清障收敛均有 scoped 证据。 |
| direct/session | supervisor fence/provision 换主、客户端重认证、旧 handle/plan/handle 拒绝、ESTALE、reconnect 与 fresh 写读回均已 PASS。 |

## 2. 仍 OPEN 的可执行缺口

### 2.1 direct/session 长时门禁的 fixture 稳定性

上一轮 `-count=2500`、3h soak **FAIL**，不能写成 PASS：

- 至少 5,642 个测试实例进入日志；
- 一次 `supervisor` 反复 `bind: address already in use`；
- 一次 provision 子进程被 `signal: killed` 后集群未 ready；
- 最后一个实例在 `backupFreeAddress` 的 `net.Listen` 内核 syscall 卡住约 2h。

根因边界在测试 fixture，而非 direct/session 产品路径：`127.0.0.1:0` 选中端口后
立即关闭，长串行运行中的无关 outbound 连接可能先占用该端口；Go 1.26 的
`ListenConfig` 还会尝试 MPTCP 分支。修复方向是：

1. 从非 ephemeral 的固定范围探测端口；
2. 显式关闭 MPTCP；
3. 每个测试结束按 LIFO 释放 claim；
4. 健康探测禁用 keep-alive，避免长 churn 累积空闲连接；
5. 先用有界 `-count=500` 复验，再决定 2–4h 独立 soak。

修复只属于测试 harness，不改 wire、Sync、RF3、Lease/Fencing、CAS 或卷格式。

### 2.2 HashiCorp 生产切换

剩余项按可执行顺序：

1. **存活 leader 自身 `RemoveServer`**：现有 netns 测试要求删除目标不是 leader，
   需要有意的 plan successor、leader 自移除、survivor 重选与旧进程不可再加入；
2. 长/部分分区与恢复 catch-up；
3. 生产 operator drain 的配置化 contract（当前有 systemd transient unit 证据，
   但仍不是 K8s/operator）；
4. 跨机、物理掉电、HSM/KMS、远程审计、24h 与正式性能。

生产默认切换继续暂停；上述外部门禁未完成前不得把 opt-in 证据写成切换完成。

### 2.3 started-rollback 真实生命周期

功能链已闭合，剩余是部署与外部边界：

- 真实生产 operator drain（systemd 之外）；
- 跨物理机、物理掉电与 24h；
- 超过四成员及 live leader 更换时的 control-only/quarantine 组合；
- 生产默认与回滚 operator runbook 的自动检查。

不得把“原始 weighted 源还在”解释成可隐式回滚；必须先做 reverse migration/merge
或证明 target 在 cut 后零写的显式 resume。

### 2.4 写路径性能

现有证据说明 8/32 writer 的 per-Client coalescing 能显著减少 proposal，但 10k
产品矩阵仍是每 writer 一个独立 SDK 进程，不能聚合。下一步：

1. 在同一产品 ELF 上跑 10k、单 Client 多 goroutine（FUSE/Afero 实际形态）的
   coalescing off/on 配对，记录 wall/p50/p95/p99、proposals/file、失败与全量读回；
2. 若仍是每文件四个持久边界主导，再评估服务端跨 session 聚合；
3. 任何候选必须保留 Sync/RF3/Lease/Fencing/CAS，带 committed/Pending
   crash-prefix、SIGKILL 冷重放和同 ELF 两轮交替 A/B；负收益完整回退。

### 2.5 RAID/EC 在线故障

剩余的代码可推进项是有界 2–4h 重建期持续写与介质抖动组合；物理热插拔、短写/
撕裂写、控制器或盘缓存掉电、跨机与正式性能仍属外部阻塞。每个独立矩阵最多
1,000,000 个文件对象/操作记录。

## 3. 执行顺序

1. **P0**：修复 direct/session soak 的端口与连接生命周期，跑有界复验并保留
   原 3h FAIL 与日志。
2. **P1**：真实 netns 四进程 HashiCorp 存活 leader 自移除/plan successor/
   survivor 重选，补产品测试或必要的最小产品修复。
3. **P2**：10k c8 单 Client coalescing 配对测量；只有证据支持的协议优化才保留。
4. **P3**：RAID/EC 有界长稳态与重建期第二故障组合。
5. **P4**：started-rollback/HashiCorp 生产 operator 契约与外部阻塞清单更新。

每步一个独立 commit；提交前执行 `gofmt`、受影响包测试、`go test ./...`、
`go vet ./...`、`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`，
并更新对应 `AGENTS.md`、`codemap/`、`.agents/note/` 与验收总表。

## 4. 不宣称

- 同宿主 netns/iptables 不是跨机分区；
- 进程 SIGKILL 不是物理掉电；
- 测试 harness 修复不是 direct/session 产品吞吐或耐久性资格；
- 任何本次计划项在对应原始日志、失败计数与读回证据齐全前都不是 PASS。

