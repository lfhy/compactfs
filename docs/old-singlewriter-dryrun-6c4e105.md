# 旧单 Writer / 分布式 c=1 对比 dry-run（6c4e105）

状态：**planned dry-run PASS；未执行 workload，不含性能结果。** 运行时间为 2026-11-23 09:07:40 +08:00（报告 `started_utc=2026-11-23T01:07:40Z`）。

## 现场

- 当前源码：clean detached `6c4e105e82c936360f5890f27381dda069dbf545`，tree `400360c072a85d629129c13c150ab3b4f6da912c`。
- legacy 源码：clean detached `f761ef6e81df0251e7d88975bea052b35d62916c`，tree `12c5a669cb345c45d94996a6805a4b35e434297f`。
- 首个分布式后代：`0213c4937e59f96449be7f6cc24e30b852e2617c`；父提交是 legacy，变更引入 `fs/cluster` 与 server 命令。
- review root：`/srv/compactfs-xfs/disk1/cpfs-oldcmp-merged-f9b7Y5rC`
- current worktree：`/srv/compactfs-xfs/disk1/cpfs-oldcmp-merged-f9b7Y5rC/current`
- 原始报告：`/srv/compactfs-xfs/disk1/cpfs-oldcmp-merged-f9b7Y5rC/reports/compare.json`
- 原始报告 SHA-256：`2fbec02e16b361ade3b0e6fd10c96ff56379c1ed595a0719ce04cfc103ed9084`
- 报告 5,641 bytes，`status=planned_dry_run`、`success=null`、`rounds=[]`、`stages=[]`、`errors=[]`。

这不是旧 `T3bJHzDl` 报告的重命名或覆盖；旧报告绑定分叉提交 `7725939`，仅为历史 provenance。本报告绑定当前合并树 `6c4e105`。

## 身份与参数

- legacy harness SHA-256：`b04f2d87ef764c78eee309ae41e72f8c79b4be31c4cee70aeffc5eb21b507f3e`
- current benchmark SHA-256：`cf2ebdc18adf5369abb11a882b30cf457d8ccd72d0ba76a04eec1e6197add294`
- current client SHA-256：`3fc6f11524f2591aec35f53b152d36d6bff647e1465446336e017e6fd17297b7`
- 计划：3 轮配对、scales `1000,10000,100000`、4 KiB payload、1 KiB append、`GOMAXPROCS=2`、`GOGC=200`、至少 10 GiB 可用空间。
- 当前侧计划保持 3 Meta Raft voter、3 RF3 Data、1 Gateway/Auth 和每阶段 1 个独立 SDK writer；legacy 侧是单进程 Native Afero/bbolt/Local。

## 环境

- host：`pve30.ihep.ac.cn`
- OS：Linux `6.12.0-211.73.1.el10_2.x86_64`，x86_64
- CPU：Intel Xeon Gold 6336Y @ 2.40 GHz，96 logical CPUs
- memory：472,208,465,920 bytes
- filesystem：XFS
- Go：`go1.26.0 linux/amd64`
- Git：`2.52.0`
- work root：`/srv/compactfs-xfs/disk1`
- 运行前可用空间：2,935,414,415,360 bytes

## 边界

- 本次只做 provenance/环境校验；未构建 benchmark helper、未启动 FUSE/RAID/集群/benchmark。
- 不是性能结果，不能据此外推旧/新吞吐、延迟或扩展性。
- 真实 `--execute` 必须使用新的输出文件，不得覆盖本 dry-run；报告中 CPU/RSS 是自有进程合计，网络为 loopback，Raft commit/fencing latency 未拆分，磁盘 usage scope 不同且禁止单一比率。
- 若实际运行前当前源码、legacy 源码、harness、环境或资源窗口发生变化，必须重新生成 dry-run。
