# 旧单 Writer / 分布式 c=1 n=1000 smoke（2026-11-23）

状态：**真实单轮 smoke PASS，不是正式性能资格，也不升级任何吞吐/回归结论。**
该运行从 clean detached `a896b9c` 验证 append 校验修复、精确抽样、fresh 工作目录和
report/summary/manifest 证据链；发现任何协调器或数据校验错误都会 fail closed。

## 身份与范围

- Current source: `a896b9cdbb555f2a84582e56eea4e86c4adc6a40`，tree
  `c03b1ebc4f153e084708863e85efa3805d7cff3b`，clean/detached
- Legacy source: `f761ef6e81df0251e7d88975bea052b35d62916c`，tree
  `12c5a669cb345c45d94996a6805a4b35e434297f`，clean/detached
- Run root: `/srv/compactfs-xfs/disk1/cpfs-oldcmp-a896-qfeVIlMv`
- Current product SHA-256:
  `b145f173f843f3d6dd03ece82e1cd94ef593287eb7c4acabf65e9b0295938276`
- Current client SHA-256:
  `33e5f3fde21e40c71dfe519f1a63c528e3b5cabf53a9cc88901a7bf2defc097c`
- Legacy helper SHA-256:
  `a8bd54580fef45500876437f15744d5702670fb0d2f596b129e4ae11ee4cb7a2`
- Legacy harness SHA-256:
  `adf8b7a50b3be71cb82e0d06835a264808699d1be742b270e0d436a724a652e6`
- Legacy variant: `legacy-f761ef6e81df`

协调器命令使用三 Meta Raft voter、独立 Auth、一个 Gateway、三个 RF3 Local Data，
每个 stage 恰有一个独立 SDK writer 进程。计划为 `oldcmp-c1`，scale `1000`，12 个
有序 action，payload `4096 B`，append `1024 B`，`GOMAXPROCS=2`，`GOGC=200`。
旧侧是 `f761ef6` 的 Native Afero/bbolt/Local 单进程 adapter，不是当前分布式
产品的 c=1。

## 工作负载窗口

- Started: `2026-11-23T01:33:28Z`
- Finished: `2026-11-23T01:38:43Z`
- Coordinator wall: `315.374297 s`
- Legacy stage wall: `2.113165524 s`（原始 legacy report）
- Current cluster/report wall: `207.4 s`（协调器 stderr；raw report 的完整字段见下）

本机环境为
`pve30.ihep.ac.cn`、Intel Xeon Gold 6336Y、96 logical CPUs、472,208,465,920 B
memory、kernel `6.12.0-211.73.1.el10_2.x86_64`、XFS、Go `1.26.0 linux/amd64`、
Git `2.52.0`。当前产品使用 loopback TCP；两侧不丢弃系统页缓存，以交替顺序和多轮
控制漂移。

## 单轮中位结果

下表只记录一次 n=1000 smoke 的机制与数值，不能当作正式 distribution 或 regression。
`legacy sync` 对应 current `sync_reopen`，确认边界不同。

| action | legacy ops/s | legacy P50/P95/P99 µs | current ops/s | current P50/P95/P99 µs |
|---|---:|---:|---:|---:|
| create | 15,341.930 | 54.944 / 126.115 / 231.047 | 460.850 | 2,173 / 2,596 / 3,165 |
| stat | 874,820.224 | 0.770 / 1.169 / 1.485 | 1,295.509 | 761 / 824 / 1,108 |
| open | 538,309.031 | 1.478 / 1.917 / 2.224 | 698.117 | 1,434 / 1,552 / 2,007 |
| list | 3,525,794.714 entries/s | 68.697 / 76.803 / 76.803 per page | 71,543.358 entries/s | 3,426 / 3,564 / 3,564 per page |
| rename | 249,872.315 | 2.225 / 4.403 / 7.575 | 458.594 | 2,173 / 2,596 / 3,103 |
| delete | 535,810.349 | 1.368 / 2.347 / 3.131 | 496.447 | 2,007 / 2,399 / 2,810 |
| random_read | 69,266.933 | 11.859 / 13.306 / 18.814 | 223.515 | 4,520 / 4,892 / 5,402 |
| random_write | 1,828.586 | 450.091 / 987.076 / 1,274.040 | 65.059 | 15,428 / 16,699 / 17,374 |
| append | 1,717.878 | 502.986 / 1,048.975 / 1,314.568 | 55.793 | 18,076 / 19,566 / 19,957 |
| sync / sync_reopen | 372,935.754 | 2.121 / 3.231 / 5.963 | 478.104 | 2,088 / 2,216 / 2,924 |
| write | 2,285.596 | 390.098 / 629.517 / 736.346 | 54.305 | 18,437 / 20,356 / 22,475 |

Current 16 个 measured stage 的 `resources.cpu_seconds` 合计为 `169.42 s`；任一步
采样的 live-process RSS 峰值和为 `357,228,544 B`。该 RSS 是 Gateway/Meta/Data/writer
各进程在该步骤的 peak 之和，不是单个服务的内存；writer_go RSS 峰和
`63,123,456 B` 与它重叠。Legacy 进程 `max_rss_bytes` 从 `28,528,640 B` 增至
`42,053,632 B`。这些是 smoke 资源观测，没有 per-role 拆分。

## 正确性与持久化边界

- Legacy 的 `create`、`list`、空目录、random-read 与 data/written 全部通过；三组
  `verify_samples` 各为 `16/16`，即 `ceil(1000/64)`，不是只检查一个正数。
- Current 的 `random_read` 为 `1000/1000` 完整 payload 字节比较；`random_write`、
  `append`、`write` 各为 `16/1000` 抽样回读，等于 `ceil(1000/64)`；所有 measured
  stage 的 `operations=successes=1000`、`failures=0`、`errors=[]`。
- Current `append` 的 offset 为 `4096`；list 返回精确 1000 names，sidecar 有 1000
  个唯一 inode；最终 metadata/data/written 清理 `delete` 均 `1000/1000`。
- Legacy durability 是本地 bbolt + Local backend；`File.Sync` 使用
  `WithSyncBackend(true)` 并等待本地 backend 持久化。Current 使用 RF3 durable
  receipts、Raft metadata commit 和 backend sync；不是两侧相同代码路径，也不能
  把 API 成功返回外推为物理掉电保证。

## Artifact 链

| Artifact | SHA-256 | Size |
|---|---|---:|
| Compare report | `25022469146cd16ce7db2916092453862e8ee11b1b9408b89df9b3d6b93709f0` | 90,615 B |
| Legacy report | `eef8915a3dfb98d62ce7496dec81ed2438fadfec8e9b562574503d5e0e717404` | 16,653 B |
| Current report | `d2e73e51f48159afd3bd2ed2e3e0a66f1917417957830a91950b9aba527185e1` | 191,490 B |
| Current summary | `08f19b341dba29259db4a0d5fc8fccb1ab952b11f9d338ff82b44e9e112930ba` | 143,273 B |
| Current manifest | `99ac146b5bccfb439f7c879eb4a9bbebca02993308fc3720970d2a144ee88f91` | 457 B |

Compare report:
`/srv/compactfs-xfs/disk1/cpfs-oldcmp-a896-qfeVIlMv/reports/compare-smoke-n1000-a896.json`

Raw legacy/current evidence:
`/srv/compactfs-xfs/disk1/cpfs-oldcmp-iyygs1e1/rounds/r1/`

协调器最终 `status=pass`、`success=true`、`errors=[]`，10 项 correctness 检查全通过；
source commits/trees 在运行前后保持 clean，product/client/ELF SHA 在整轮稳定。运行
结束后无该 run 的进程或端口残留。

## 磁盘观测

Legacy 观测是完整 benchmark volume 的最终状态：`21,233,664 B` allocated、
`18,456,576 B` apparent、4,001 个普通文件。Current 只是三个 RF3 Data object roots，
在 legacy-equivalent namespace 状态下：`113,737,728 B` allocated、`56,558,496 B`
apparent、24,768 objects；不含 Meta bbolt/WAL、inventory、logs，且保留 immutable
overwrite/append 版本。两 scope 不同，所以正式 suppress 单一物理占用比率。

## 边界

- 本记录只是单轮 n=1000 smoke，不是 3 轮正式矩阵，不是 Million-file 数据基准，
  也不是旧/新单 Writer 的最终性能报告。
- 两侧客户端、路径形状、RPC 数量、rename/delete lookup 粒度和确认边界不同；结果
  只能称 adapter-normalized same-host end-to-end smoke。
- 无 RAID/EC、跨物理机、物理掉电、torn write、任意网络分区、分布式 GC 或传输中
  lease heartbeat。Raft commit/fencing latency 未单独测量。
- 保留该 smoke 原始报告；后续正式运行使用全新路径，不覆盖本证据。失败报告也必须
  原样保留，不能改写为 PASS。
