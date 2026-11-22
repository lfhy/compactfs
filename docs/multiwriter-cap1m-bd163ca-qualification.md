# `bd163ca` 百万文件 cap1m 资格报告（2026-11-23）

本报告只资格化一次独立的真实 `cap1m` 运行，不把结果回填为后续 HEAD、跨物理机或数据吞吐结论。原始证据根：

`/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-bd163ca-KjgFWOzzWA`

入口：`/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-bd163ca-KjgFWOzzWA/EVIDENCE.md`、`audit/verification.json`、`SHA256SUMS`。独立验证 exit 0，44 项 checks 通过、`failures=[]`；证据根 149 个原始日志/结果记录均有字节数与 SHA-256 清单。

## 身份

| 项目 | 值 |
|---|---|
| Source commit | `bd163cac35034511bfab0c32ac1cf1d4c527fcde` |
| Source tree | `a97d9666f4f15247c38a69685200ead40cf2eddb` |
| Source 状态 | clean detached clone；runner `--build-binary` |
| 产品二进制 SHA-256 | `551c879058eac62c0d25cf6c53d38ff4aa11a7ea939df25a9038306a5c9aa6ab` |
| Client SHA-256 | `a5114b9821f307bbfeb8913598cc955967002837358b3f72e448b582ff9f7144` |
| Harness SHA-256 | `419ae3eb2c4fac1e32784a3c71743bc9024da9c415407504ad5fa7818747107d` |
| Report SHA-256 | `7f954837686cd780ffbe2f7891e0efbfc68984e3f7a3b668d16aa7f9d4d50f08` |
| Summary SHA-256 | `9512e03e1d5e9c829326e5622aadf841d6a825b519c7230b2b36513cc80ccada` |
| Manifest SHA-256 | `d623c0be49b9d741c5fbc3902b6d352dd0485c7fc5fc054b03efa65446b6f340` |
| `SHA256SUMS` 自校验 | `95c69ac2c9ab2c7b8797e6f1c946686413e473c95300fe4a9137fff539a5cd98` |

模块元数据显示 `vcs.revision=bd163ca...`、`vcs.modified=false`、`CGO_ENABLED=0`、Go 1.26.0 linux/amd64。运行期间主工作树被其他工作推进到 `bf609c5`，但本 run 的 detached source 始终为 `bd163ca`，不能把结果回填到 `bf609c5` 或更晚 HEAD。

## 规模与结果

这里 1,000,000 是 **namespace cardinality**，不是 1M 数据量。实际为 1,000,000 个零字节普通文件、0 个 benchmark 创建目录、1,000,000 个 namespace entries。

- `success=true`、`error=null`、runner 退出码 0
- 开始 `2026-11-22T22:01:07Z`，结束 `2026-11-22T22:52:06Z`，共 **3,059 秒 / 50m59s**

| Stage | 并发 | 操作 | 成功/失败 | 耗时 | 速率 | P50 / P95 / P99 |
|---|---:|---:|---|---:|---:|---:|
| Seed，setup-only | 32 | 1,000,000 files | 1,000,000 / 0 | 2,198.390 s | 454.880 ops/s | 70,876 / 75,214 / 95,390 µs |
| Lookup | 32 | 1,000,000 | 1,000,000 / 0 | 269.838 s | 3,705.998 ops/s | 8,517 / 9,592 / 10,179 µs |
| Stat | 32 | 1,000,000 | 1,000,000 / 0 | 543.263 s | 1,840.749 ops/s | 17,374 / 19,182 / 20,763 µs |
| List | 1 | 1,000,000 entries | 1,000,000 / 0 | 14.080 s | 72,230.421 entries/s | 3,564 / 3,708 / 4,176 µs/page |

另有 32 MiB 同 inode、不同 1 MiB 范围的双 Writer 正确性检查：32/32 成功，第三方进程完成完整 SHA-256 校验。

## 身份集合与清理

- List sidecar 8,000,000 bytes，SHA-256 `3e6c8adb95865e56d07129354b8e1fccf14d933575ef9f9a2297844022fce917`。
- 独立扫描确认 1,000,000 个 little-endian `uint64`、全部非零、全局唯一、严格递增，最小 inode 3、最大 1,000,002。
- List 为 c=1，证明单次 list 结果是单一全局身份集；不覆盖跨 worker sidecar 归并。
- Runner 拥有 110 个进程（8 startup、100 writer），`still_running_owned=[]`、`cleanup_errors=null`。
- 8 个 benchmark 端口均不再监听；无证据根挂载；既有 `/cpfs` 挂载未被触碰。
- 三个 Meta `namespace.db` 各 `318,844,928` bytes。
- 最终 work tree 使用 14,375,350,272 allocated bytes（14.0 GiB），14,021 files。

## 环境

单共享主机、loopback TCP、1 Gateway、独立 Auth、3 Meta Raft voter（权重 120/100/80）、3 个独立 RF3 Local Data。Metadata bbolt、无 cache、raw codec、1 MiB chunk、无 writeback、`sync-mode=backend`、Gateway proxy。主机接口计数是 host-wide 观察，不是应用 payload 或跨机吞吐。

## 边界

- 只绑定 `bd163ca`；当前及后续 HEAD 的存储路径虽未变，也必须重新运行最终门禁，不能直接沿用本报告。
- 是 1M 空文件 namespace，不是 1M 大文件或 1M 数据对象。
- Seed 为 setup-only，不能当作带 sync 的 Create 吞吐；Lookup/Stat/List 是元数据读，不是数据读写。
- 共享主机 loopback，不是隔离峰值或跨物理机吞吐。
- 不覆盖 RAID/EC、断电/torn write、跨机故障或旧版单 Writer 对照。
- `rss_peak_sum_bytes` 是阶段内全部采样 writer/服务进程的 RSS 峰值之和，不能归因给单个 server；后续 profile 需单独采集 server heap/RSS。

## 与当前实现的性能关系

本 run 的 seed 454.9 ops/s 与先前 `34ff102` evidence 的 create 415–436 ops/s 同量级；stat 1,840.7 ops/s、lookup 3,706.0 ops/s 明显高于数据写约 58 ops/s。后续优化以本报告和当前 HEAD 的 smoke/profile 为基线，分别记录元数据提交和 RF3 数据写的前后对比，不把 cap1m 读结果与数据写结果混为一项。

