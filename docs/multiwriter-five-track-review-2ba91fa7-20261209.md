# Multi-Writer 五条线复核与执行计划（2026-12-09，HEAD `2ba91fa7`）

本文件只复核当前事实并重排下一步，不新增 PASS。复核起点工作树干净，
HEAD 为 `2ba91fa7`（`feat(server): wire optional Authority group commit`）。
事实以源码、提交、已入仓测试记录和实测日志为准；同宿主 loopback、
SIGKILL、systemd transient unit、netns/iptables 都不能外推为跨物理机或掉电。

## 1. HashiCorp 生产切换

**已闭合 scoped**

- `--consensus-engine=hashicorp-raft` 打开 engine identity、FSM、mTLS/peer pin、
  snapshot 与成员接线；真实三进程选主、leader SIGKILL、同根重启追平、旧 writer
  fencing 均有产品 ELF 证据。
- 计划内动态成员：canonical membership plan、在线安装、AddVoter、
  RemoveServer、逐进程证书轮换、双人审批与本地审计；四 Meta + 三 RF3 Data
  的真实产品组合已在 systemd transient unit 下通过。
- 真实源 capture → conversion → seed → target serving → started-rollback
  全链已包含审计、target stop、control-only、quarantine、End `closed` 和
  post-closed 写读。

**仍未闭合**

- 新建/迁移集群的生产默认仍是 weighted；HashiCorp 需要显式 engine 配置，
  默认切换与回滚策略没有生产变更单级别的演练。
- 审批 token 是每进程内存状态，审计是本地 JSONL；不是分布式双控、HSM/KMS
  或远程不可抵赖审计。
- Kubernetes/operator、跨物理机、物理掉电、24h retention 和正式性能仍是外部
  阻塞或未执行项。

## 2. started-rollback 真实生命周期

**已闭合 scoped**

- 三/四成员真实产品进程完整链：prepare/fence/Begin、owner_drained、真实
  target-stop RPC、proof、whole-root control copies、control-only 选主、
  quarantine、End→`closed`、post-closed full Meta 重启、exact fence clear、
  pre-cut 读回和新写。
- 多个 coordinator SIGKILL 窗口、offline owner-proof 重试、真实 systemd
  transient unit、真实 source-capture 入口均已覆盖。
- serving drain 与 migration hold 的边界已记录：hold 期间使用
  `begin_under_migration`，普通 active-leader drain 不可用。

**仍未闭合**

- 任意 >4 成员编排、动态移除后的 rollback、统一 operator drain 与 rollback
  生命周期仍需产品协议；不能仅靠测试 fixture 自停进程。
- K8s/operator、跨物理机、物理掉电、24h retention 和正式性能 OPEN。

## 3. 写路径性能

**当前事实**

- 10k 产品矩阵（`524a6f18`）中位：scalar 73.50 files/s，K=8 121.87
  files/s（1.658x）；c=1 74.74，c=8 126.72 files/s（1.695x）。
- 产品 K=8 deferred-grant 1k A/B：228.03→255.22 files/s（+11.92%）；scalar
  持平。
- 同宿主 fixture 的 per-Client scalar coalescing：8 writer 90.37→187.3
  files/s（2.07x），但独立 writer 进程不共享 Client；32 writer 只到 1.71x。
- group commit 已产品接线且默认关闭。共享 `writerlease`/state-reading domain
  仍在提案前拒绝，再单 caller 重试；已有 8-writer 负向 A/B 归因于
  `Namespace.mutationMu` 和逐命令持久边界，不能声称吞吐收益。

**下一步**

1. 在 disk4 用当前 HEAD 产品 ELF 重跑独立 10k `writepath` c=1/c=8，
   确认 recent deferred grant、placement prime、v4 release、Data 准入修复
   后的实际位置；0 失败、全量读回、RF3 关联必须同时成立。
2. 在同一矩阵上做 group-commit off/on 配对（默认仍关闭）；若没有净收益，
   保留负结果，不为了“看起来快”改默认。
3. 真正的结构优化仍是减少 scalar 每文件的控制/持久边界：create+lease 与
   begin+prepare 的融合必须先证明 committed/Pending 崩溃前缀、
   namespace 冲突和重放语义；不能关闭 Sync、RF3、Lease/Fencing/CAS。
4. 100k/1M、32+ writer 尾延迟、跨机、掉电和正式性能继续保持 OPEN。

## 4. RAID/EC 在线故障与重建期间写入

**已闭合 scoped**

- 八种布局功能证据、真实 loop+dm+ext4 内核 EIO、双成员故障（raid10/
  raid50/raid60/ec）、重建期持续写、commit-record EIO、rebuild sidecar v2、
  100k raid10+ec 重建窗口 8-writer 单轮诊断。
- 修复了整组无可枚举成员时错误缩小 `Total` 并发布 `complete` 的 fail-open。

**仍未闭合**

- 物理热插拔、短写/撕裂写、控制器或盘缓存掉电、跨物理机、24h 和正式性能。
- degraded-write 产品策略仍默认 fail closed；在没有明确数据安全规格前不得
  为了可用性放宽。

## 5. direct/session 门禁

**已闭合 scoped**

- 真实换主下旧 session/handle 的 begin/commit/publish_commit 均
  `EBADF`/`ESTALE`；旧 `session.close` 幂等且不改变 mapping。
- receipts 已验证但 publish range 未提交时 leader SIGKILL：replacement 丢弃
  未提交范围，旧 lease 被 fence，新 writer 在旧 expiry 前提交。
- 客户端断线重连关闭旧 fenced session，释放 handle/plan；旧 mapping 不复活，
  orphan 不覆盖已提交映射。
- replicated deletion fence 下在线 GC 清理真实三 Data 孤儿副本。

**仍未闭合**

- 24h retention 真实时间窗、跨物理机、物理掉电、动态成员后的长期组合。
- 不能再用进程内 mutex/TTL 补一致性；剩余项依赖 durable lease、generation、
  replicated fence。

## 执行顺序（本轮）

1. 当前 HEAD 的 10k 产品 writepath 重测（c=1/c=8），记录真实 p50/p99、
   proposals/entries/meta-syncs、0 失败和全量读回；不升级为正式性能。
2. group-commit off/on 同 ELF 配对诊断；默认保持关闭，除非多轮证明净收益。
3. 若重测仍显示固定成本瓶颈，再做 create+lease+begin+prepare 的可行性与
   crash-prefix 设计；不得直接合并持久化边界。
4. 物理 RAID/EC、跨机、掉电、24h、K8s/operator、HSM/KMS 继续作为外部阻塞
   明确记录，不用模拟冒充。

## 外部阻塞

- 跨物理机：需要第二台主机和真实网络。
- 物理掉电：需要可断电测试机/电源控制。
- 物理 RAID/EC 故障/热插拔：需要可牺牲设备。
- 生产 24h retention：需要真实时间窗口与容量计划。
- 正式性能资格：需要与生产拓扑一致的跨机环境。
- K8s/operator、HSM/KMS、远程不可抵赖审计：需要真实基础设施。

