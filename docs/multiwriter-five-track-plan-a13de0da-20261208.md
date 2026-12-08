# Multi-Writer 五线剩余缺口与执行计划（HEAD a13de0da，2026-12-08）

本文复核 `a13de0da` 的源码、测试、最近提交与验收矩阵，给出剩余缺口的执行顺序。
它不新增 PASS，也不改变任何默认 durable、Sync、RF3、Lease/Fencing 或卷格式边界。
基线复核见 [d61bfea4 五线复核](multiwriter-five-track-review-d61bfea4-20261208.md)；
本文只记录该复核之后的增量与下一批工作。

## 0. 增量

- `11fdec8c`：`BoltEngine.CommitCount()` 只读诊断；整文件 scalar/K=8 batch 归因到
  leader native/meta 2.000→0.250 commit/file、3.000→0.375 Sync/file，中位 2.728x。
- `a13de0da`：真实 `backend.Local` raid5/ec(k=4,m=2) 失成员后 16 goroutine × 25 次
  完整读逐字节一致；`Stat` 在冗余不完整时继续 fail closed；恢复后读/Stat 恢复。

两线因此各自只剩“组合/规模/物理”缺口，不再是单点功能缺口。

## 1. 五线状态与下一动作

### 1.1 HashiCorp Authority 生产切换

已闭合（同宿主、真实 ELF/bbolt/mTLS）：capture→conversion→seed→held target→activation→
serving→leader SIGKILL→replacement→旧 writer `EBADF`→成员重启追平；Auth/Meta 的
netns/veth/iptables 多数派丢失；真实三 Meta+三 Data 的离线多成员 prepare/rollback。

仍 OPEN：

1. 生产 supervisor 的真实 drain，而非 fixture 的 owned-process 停止窗口。
2. 已启动 HashiCorp 目标的多成员回滚演练（现只有单节点“拒绝回滚”负向）。
3. >3 成员的多故障/脑裂；跨物理机；物理掉电；正式性能与长稳态。

下一动作（按依赖）：

- 先把真实 drain 做成可重复的外部编排：停业务/导出→确认无新 writer→同一 cut 采集；
  仍只算同宿主。
- 再在同一真实 target 上跑多成员 `rollback` 负向：目标已启动后必须 fail closed、
  不建 quarantine、不改 destination 权威库，并给出逐成员证据。
- 跨机与掉电保持 OPEN，不用 loopback/netns 冒充。

### 1.2 started-rollback 真实生命周期

已闭合（同宿主、产品 ELF）：prepare→owner_drained→三 target-stop→proof→whole-root
control copies→control-only→quarantine→End→`closed`；全部 marker 之后协调者 SIGKILL
的离线恢复；目标停止后重开 fenced End。

仍 OPEN：

1. 产品层“只停了一部分 target、尚未全部 marker”时协调者崩溃的真实窗口。
   `cmd/cluster` 的两阶段 partial-stop 重试只是包级证据。
2. 生产 supervisor drain；>3 成员多次故障；跨机；掉电；正式性能。

下一动作：在真实 ELF 上增加仅测试用的单成员停止屏障（或先让一个成员 endpoint
不可达），让协调者在“一停两未停”窗口 SIGKILL，再离线恢复：必须不重复 Stop/Wait、
不伪造 completion、未停成员保持可启动，最后仍能到 `closed`。若无法在不改产品语义的
前提下注入，则保持 OPEN，不用包级测试冒充。

### 1.3 写路径性能

已闭合（同宿主）：冗余 meta fdatasync 去除；同步 `Update` 的 61–69/640 commit 分组
归因；`ExternalVersion` 复用；整文件 scalar/K=8 batch 对称 A/B 与 commit/sync 归因；
leader native commit/sync 按整文件 lane 归因。

仍 OPEN：

1. `placement.db`/`raft.db` 的端到端 commit 归因（当前计数不含它们与 Data fsync）。
2. K=8 在 8/32 并发 writer 下的 batch 矩阵：mapping commit 是否仍由到达顺序主导。
3. descriptor/目录同步与三副本 fsync 占比；跨机；正式性能。

下一动作：先扩展现有 fixture 到 8/32 writer × K=8 的对称矩阵，报告 files/s、
ns/file、meta-commits/file 与每 lane 的失败数；只加只读诊断，不关 Sync、不放大
batchWindow、不降 RF3。placement/raft 的计数只有在能证明“不改变分组/持久化”后加。

### 1.4 RAID/EC 在线故障 + 重建期间写入

已闭合：真实 Local 重建、后台状态机、SIGKILL 续跑、重建期写入、成员再失、partial
part EIO、partial record 收敛、并发降级读。

仍 OPEN：

1. 后台 rebuild 与并发降级读同时进行的吞吐/延迟矩阵。
2. degraded write 是否显式 opt-in（默认必须继续 fail closed）。
3. 物理 EIO/短写/torn write/热插拔；生产保留期演练；跨机；掉电。

下一动作：让 raid5（1 失）与 ec(k=4,m=2)（2 失）在真实后台 rebuild 运行时，
持续多 reader 完整读并记录成功率/延迟；rebuild 完成后再验一次。若读在 rebuild
期间出现不可解释的失败，先修再谈吞吐。

### 1.5 direct/session 门禁

已闭合：门禁台账；真实 netns/iptables 换主后旧 session/handle 全部 `EBADF`；
publish-before-commit 子进程 crash→replacement instance→真实 GC；三成员 orphan sweep。

仍 OPEN：

1. 一次组合：真实 Raft leader change × publish-before-commit 崩溃 × 保留期到期 ×
   物理 orphan GC。当前是分别证明，且 GC 用的是 replacement instance，不是换主后的
   leader。
2. 生产 24h 保留期演练（测试缩短 TTL 不算）。
3. 跨机；掉电。

下一动作：在现有真实三 Meta 换主 fixture 里保留 published-but-uncommitted 对象，
换主后确认旧租约被 fence，再用受控测试 TTL 跑真实 `Store.GC`，验证 placement prune、
三成员物理删除、baseline/readback 保留。产品默认保留期不可缩短；24h 演练保持 OPEN。

## 2. 执行顺序（本轮）

1. 写路径：8/32 writer × K=8 对称矩阵（绑定 `CPFS_WHOLEFILE_BENCH_ROOT` 到 disk4）。
2. RAID/EC：rebuild 期间并发降级读矩阵。
3. started-rollback：产品 partial-marker 崩溃窗口。
4. Authority：已启动 HashiCorp 目标的多成员 rollback 负向演练。
5. direct/session：leader change × crash × retention × GC 组合；生产 24h 保持 OPEN。

每项独立提交；每步更新分层 AGENTS、`codemap/`、交接笔记、验收矩阵与最终报告。

## 3. 测试耗时与稳定性

本线程观察到的最长项不是单元测试，而是真实产品 ELF 多进程门禁（8–20s/次）与
崩溃恢复（约 11s/次）。优化顺序应是：先消除已记录的 flake（`utils/hashicorpraft`
端口探测后释放、并行测试可能抢占），再减少同一产品链的重复构建，最后才考虑
缩短真实生命周期测试；不得用“更快”为由删掉故障窗口。

## 4. 证据边界

- 单机 loopback/netns/veth/iptables 是真实内核网络与真实进程，但不是跨物理机。
- 进程内/子进程故障注入不是物理 EIO、短写或 torn write。
- 缩短 TTL 是受控测试保留期，不是生产 24h 演练。
- 每个独立基准矩阵最多 1,000,000 文件对象/操作记录。
