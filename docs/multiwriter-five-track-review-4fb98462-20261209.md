# Multi-Writer 五线复核与执行计划（HEAD 4fb98462，2026-12-09）

本文只做复核和排序，不新增 PASS，不改变默认 Sync、RF3、Lease/Fencing、卷格式或生产
配置。事实依据是当前源码、`go.mod`、测试、最近提交、验收矩阵和交接笔记。

基线：

- HEAD `4fb984628f50e6c337aa42ea469ffa7521daf9ec`，
  `fix(files): admit K=8 batches under production MaxPlans`；
- 工作树干净；
- 另一 worktree `/root/compactfs-authority-engine2` 在
  `feat/authority-hashicorp-engine` 分支，HEAD `7dd4e39d`，工作树干净。
  它的 `caa53dd5`（HashiCorp Authority runtime）早于 main 的多次
  conversion/first-start/serving/rollback 修正；main 的
  `fs/cluster/authority/hashicorp_authority.go` 已是 1150 行的演进版本。
  该分支内容被 main 取代，不 cherry-pick，也不修改该 worktree。

## 1. 自 a13de0da 计划以来的增量

以下都已是源码中的事实，不再是计划：

1. 生产 `MaxPlans=64` 下 8 writer × K=8 整文件批次全部准入，无 scalar fallback；
   `MaxPlans+1` permit 的独立缺陷一并修复。
2. 8/32 writer × scalar/K=8 矩阵与 1/8/32 writer bbolt 归因已完成。
3. 重建窗口内 raid5/ec 的并发降级读、重建期持续写、成员再次丢失后的可恢复失败
   已完成。
4. 真实产品 ELF 的 started-rollback 部分 stopped-marker 崩溃窗口、
   三成员已启动目标的 legacy rollback 拒绝、完整 target-stop→proof→control→
   quarantine→End→`closed` 链已完成。
5. direct/session 的换主门禁、publish-before-commit 崩溃、replacement-instance
   物理 orphan sweep 分别完成。
6. 真实三进程 HashiCorp 目标从 weighted source 的 capture→conversion→receipt→
   seed→first-start→activation→serving→pre/post cut→leader SIGKILL→旧 writer
   拒绝→重启追平已完成同宿主证据。

## 2. 五线剩余缺口

### 2.1 HashiCorp Authority 生产切换

已闭合的是引擎选择和同宿主真实生命周期：

- `cmd/cluster.AuthorityConfigChecked` 在显式
  `--consensus-engine=hashicorp-raft` 时加载 mTLS 证书、CA、静态成员和 peer pin；
- `ApplyConsensusOverride` 拒绝已 HashiCorp 身份的 weighted 降级；
- `Open` 在创建 marker 前绑定 target manifest、member identity、epoch 和
  certificate fingerprint；
- 真实三进程选主、快照/恢复、leader SIGKILL、旧 writer `EBADF`、成员重启追平。

仍 OPEN：

1. 生产 supervisor/operator 的真实 drain。当前 fixture 使用 owned-process
   停止和 caller-owned quiesce，不是生产 supervisor 的停业务/导出排空。
2. 已启动 HashiCorp 组的成员重启/重入、成员移除语义的真实三进程回归。
   移除/成员集不一致的库级预检已存在，但还没有 started group 的真实进程证据。
3. 跨物理机、物理掉电、长稳态与正式性能。这三项在本机不能用 loopback/netns
   或缩短 TTL 冒充。

下一动作：在现有真实三进程 seeded target 上先做“停一个 follower→同身份重启→
追平 post-cut entry”，再做“减少静态成员启动必须在绑定 Raft 前 fail closed”。
这两项不改变生产协议，只补真实进程边界。

### 2.2 started-rollback 真实生命周期

已闭合：prepare→`owner_drained`→真实 target-stop RPC→`target_stopped`→target
proof→whole-root control copies→三 control-only→quarantine→End→`closed`；
部分 marker 崩溃、全部 marker 后崩溃、控制协调者崩溃恢复；已启动三成员目标拒绝
legacy 离线 rollback。

仍 OPEN：

1. 同一负向演练走产品 `server migration-authority`/root-set rollback CLI，而不是
   只调用库函数。
2. 生产 operator/supervisor drain；跨机；掉电；正式性能。
3. 成员重启后的 rollback/End 语义，以及 >3 成员的多次故障。

下一动作：优先把已启动三成员 rollback 的产品 CLI 路径补成真实进程负向证据；
如果 CLI 入口和库入口无法在不复制 fixture 的前提下共用，就把 CLI 绑定测试放在
`cmd/server` 的真实 ELF 测试里，不伪造子进程调用。

### 2.3 写路径性能

已闭合：生产 64 plans 的 8×K=8 准入；scalar/K=8 对称 A/B；8/32 writer 矩阵；
leader native/meta commit/sync 归因；同步 bbolt Update 的分组归因；确定容量拒绝的
有界重试。

仍 OPEN：

1. `placement.db` 和 `raft.db` 的端到端 commit/sync 归因。当前只统计 leader
   native/meta，不能回答余下 0.619 commit/file 和 0.744 sync/file 中 placement
   与 Authority 的比例。
2. `>64` live plans 的容量/队列策略。当前等待是 ctx 有界的确定 `EAGAIN`，不是
   FIFO，也没有饥饿保证。
3. 32×K=8 的吞吐结论；跨机；正式性能。

下一动作：先增加只读诊断计数并跑同一 8×K=8 lane，分别报告 placement 与
Authority 的 commit/sync；只有在归因证明存在可合并的持久边界后才改生产路径。
不在确认路径上加 sleep/window，不关 Sync。

### 2.4 RAID/EC 在线故障与重建期间写入

已闭合：真实 Local 的 RAID/EC 成员在线替换；后台 rebuild 状态机与 SIGKILL 续跑；
重建期写入；成员再失后的可恢复失败；partial part/record 的 EIO；并发降级读。
默认 degraded write 仍然拒绝。

仍 OPEN：

1. EC(k=4,m=2) 在第二成员路径不可读时的 tolerant rebuild。逻辑读仍能完成，但
   `Repair` 的严格 record 读和逐成员写入会在缺失路径 fail closed；当前只能保留
   cursor，等成员恢复后继续。
2. 显式 operator-declared unavailable member 策略：跳过该成员写入、从冗余重建
   payload、保留 pending repair 证据，恢复后收敛。不能隐式忽略任意错误。
3. degraded-write opt-in 的产品语义；物理 EIO/短写/torn write/热插拔；跨机与掉电。

下一动作：先设计并版本化 rebuild sidecar v2（保留 v1 可读和迁移/拒绝测试），
再实现单成员 unavailable 的 EC 重建：读用非严格 record 但要求所有 failure 都来自
声明成员且 live 副本仍一致；写只落到可用成员；pending repair 持久化；恢复后用同一
状态收敛。此项风险最高，不能和写路径优化混在一个提交。

### 2.5 direct/session 门禁

已闭合：真实 netns/veth/iptables 换主后旧 session/handle `EBADF`；publish-before-
commit 子进程崩溃→replacement instance→真实 GC；三成员 orphan sweep；门禁台账。

仍 OPEN：

1. 一条组合时间线：真实三 Meta Raft leader change × publish-before-commit 崩溃 ×
   受控测试保留期到期 × 真实 `Store.GC` 物理删除。当前换主与 crash+GC 是分别证明，
   GC 使用的是 replacement instance，不是换主后的 leader。
2. 生产 24h retention 演练（缩短测试 TTL 不算）；跨机；掉电。

下一动作：复用现有真实三 Meta 换主 fixture，保留一个 published-but-uncommitted
对象，换主后确认旧租约被 fence，再用测试 TTL 跑真实 GC，验证 index prune、三成员
物理删除、baseline/readback 保留。生产 24h 保持 OPEN。

## 3. 执行顺序

1. **HashiCorp started group 的重启/重入与成员集移除负向**（真实三进程，test-only）。
2. **started-rollback 产品 CLI 的三成员已启动 rollback 负向**（真实进程/CLI 绑定）。
3. **direct/session 换主 × publish 崩溃 × 保留期 × GC 组合**（真实换主 fixture）。
4. **RAID/EC 显式 unavailable member 的 tolerant rebuild v2**（格式版本、迁移、
   fail-closed 边界和恢复收敛；预计拆成设计/格式与实现/回归两个提交）。
5. **写路径 placement/raft 归因**，再根据数据决定是否做 `>64 plans` 容量策略。
   HashiCorp 跨机/掉电和生产 supervisor drain 保持 OPEN，另写运维证据清单。

排序理由：前两项在现有真实进程 fixture 上即可完成，风险低且直接补生产切换的
边界；第 3 项补 direct/session 的组合缺口；第 4 项涉及 sidecar 格式，单独隔离；
第 5 项先归因再优化，避免用“更快”掩盖持久边界变化。

## 4. 每个提交的验证口径

- 源码改动：gofmt，受影响包测试，`go test ./...`，`go vet ./...`，
  `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`。
- 并发/生命周期/取消：相关包追加 `CGO_ENABLED=1 GOWORK=off go test -race`。
- 真实三进程测试：至少 normal `-count=2`，必要时 focused race；记录隔离根、
  binary SHA-256、term/leader/sequence 和失败注入点。
- 基准/测试数据只写 `/srv/compactfs-xfs/disk2`、`disk4` 隔离目录；
  不触碰 `/data1`，不停任何活负载服务。
- 每个独立功能一个 commit；同步分层 `AGENTS.md`、`codemap/`、`.agents/note/`、
  验收矩阵和必要文档。

## 5. 外部阻塞与不可伪造边界

- 单机 loopback、netns、veth、iptables 是真实内核网络和真实进程，但不是跨物理机。
- 进程内/子进程故障注入、dm-error、缩短 TTL 都不是物理掉电、热插拔或生产 24h
  保留期。
- 生产 supervisor drain 必须来自真实编排和真实导出/句柄排空；fixture quiesce
  不能替代。
- 正式性能资格需要独立 auditor、绑定 commit/二进制/数据集和多次重复；当前
  1/8/32 writer 数据只是同宿主控制面证据。

## 6. 测试成本观察

最慢的是真实产品 ELF 多进程门禁（8–20s/次）和崩溃恢复（约 11–13s/次），不是
单元测试。优化顺序仍是：先消除已记录 flake（端口探测后释放、并行抢占），再减少
同一产品链重复构建，最后才考虑缩短真实故障窗口。不得删测试或缩短真实生命周期
来换“更快”。

