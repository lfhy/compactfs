# `f97823c` 百万文件 cap1m 资格报告（2026-11-23）

本报告资格化一次独立、真实、当前基线的 `cap1m` 运行。它只绑定 `f97823c` 的 clean detached source，不回填为后续 HEAD、数据吞吐、RAID/EC、崩溃恢复或跨物理机结论。

原始证据根：

`/srv/compactfs-xfs/disk4/cpfs-mw-cap1m-f97823c-qICTWvEZUl`

关键入口：`cap1m/report.json`、`cap1m/summary.json`、`cap1m/summary.json.artifacts.json`、`audit/verification.json`、`audit/raw-log-inventory.json`、`audit/raw-result-inventory.json`。独立验证器以 no-replace 方式写出 `audit/verification.json`，结果为 `success=true`、51 项 checks、`failures=[]`；它没有打开 bbolt 数据库，也没有向 benchmark 进程发送信号。

## 身份与产物

| 项目 | 值 |
|---|---|
| Source commit | `f97823cf699471a0483180d7cda15a2ebe17aa06` |
| Source tree | `e3dcc87cf8955cbb232d7128c8409102f4cbf50b` |
| Source 状态 | clean detached clone；runner `--build-binary` |
| 产品二进制 SHA-256 | `3bf8c1dca6885d88b4e09e6bc256daa58a630a420f404ab68ee52e4ef2480b1f` |
| Client SHA-256 | `a5114b9821f307bbfeb8913598cc955967002837358b3f72e448b582ff9f7144` |
| Runner SHA-256 | `91653986d304c55eb776c7bee0aa63b4c34ccea7536a0b35dcc148c5254b389f` |
| Report SHA-256 | `25ce45608e09e894fe01457b5cae11030d25b44928bbc2271930e2800c3cf89d` |
| Summary SHA-256 | `01188c896db3dd5d905702c3e9d0ae258530590d142a34ef622371b826f885db` |
| Manifest SHA-256 | `3b7b61bf35bbcc4e220fef85945a3aa1422b7ccea0629215d4f471c2c36d5a15` |
| Verification SHA-256 | `6d0a448633695ae9985af46780f1d81ec132b97524b7fdef2add2d3a2d5f9e55` |
| Validator SHA-256 | `05bf5d5c49e46a55bfa9235e2064bb9d16e15c66424f535ea5d1574f3e66c57d` |
| Schema SHA-256 | `a43fa2ab43894899d05ae69d9bb5036b95d307515ef885ac4b6e417b2697e99d` |
| Raw log inventory SHA-256 | `93c91be6a641fa2bdbdef9489427bb6b510d9287e5988dca19e9ab202ebcaa8d` |
| Raw result inventory SHA-256 | `589570a39c9ae886c6235b3b54ada95daf97ac3217b17ca3b776acb50a360635` |

模块元数据显示 `vcs.revision=f97823c...`、`vcs.modified=false`、`CGO_ENABLED=0`，Go 1.26.0 linux/amd64。当前主工作树后来可以继续前进；该 run 的 detached source 始终为上面的 commit/tree。

## 规模与结果

这里的 1,000,000 是 **namespace cardinality**，不是一百万字节，也不是一百万个数据对象。最终为 1,000,000 个零字节普通文件、0 个 benchmark 创建目录、1,000,000 个 namespace entries。

- `success=true`、`error=null`、runner exit 0。
- 开始 `2026-11-22T23:25:04Z`，结束 `2026-11-23T00:16:26Z`，共 **3,082 秒 / 51m22s**。
- 每个 stage 的记录上限为 1,000,000；累计 measured operations 为 3,000,032，但累计值不是本 profile 的硬上限。

| Stage | 并发 | 操作 | 成功/失败 | 耗时 | 速率 | P50 / P95 / P99 |
|---|---:|---:|---|---:|---:|---:|
| Seed，setup-only | 32 | 1,000,000 files | 1,000,000 / 0 | 2,213.473 s | 451.780 ops/s | 70,876 / 76,719 / 93,519 µs |
| Lookup | 32 | 1,000,000 | 1,000,000 / 0 | 274.378 s | 3,644.662 ops/s | 8,688 / 9,784 / 10,382 µs |
| Stat | 32 | 1,000,000 | 1,000,000 / 0 | 546.637 s | 1,829.388 ops/s | 17,374 / 19,566 / 20,763 µs |
| List | 1 | 1,000,000 entries | 1,000,000 / 0 | 14.131 s | 71,921.203 entries/s | 3,564 / 3,708 / 4,094 µs/page |

另有 32 MiB 同 inode、不同 1 MiB 范围的双 Writer 正确性检查：32/32 成功，0.931 秒，第三方进程完成完整 SHA-256 校验。该检查证明两个独立 SDK 进程可以共同写入不同范围，不等同于数据吞吐资格。

## 身份集合、存储与清理

- List sidecar 8,000,000 bytes，SHA-256 `3e6c8adb95865e56d07129354b8e1fccf14d933575ef9f9a2297844022fce917`。
- 独立扫描确认 1,000,000 个 little-endian `uint64`、全部非零、全局唯一、严格递增；最小 inode 3，最大 1,000,002。
- List 为 c=1；它证明单次 list 是完整全局身份集，不覆盖跨 worker sidecar 归并。
- 三个 Meta `namespace.db` 各 318,840,832 bytes。
- 最终 work tree 使用 14,374,879,232 allocated bytes（14.0 GiB）、14,021 files。
- Runner 报告拥有 110 个进程（8 startup、100 writer），`still_running_owned=[]`、`cleanup_errors=null`。
- 8 个 benchmark 端口均已停止监听；无残留证据根进程；无证据根挂载；既有 `/cpfs` 挂载未被触碰。

## 环境

单共享主机、loopback TCP、1 Gateway、独立 Auth、3 Meta Raft voter（权重 120/100/80）、3 个独立 RF3 Local Data。Metadata bbolt、无 cache、raw codec、1 MiB chunk、无 writeback、`sync-mode=backend`、Gateway proxy。主机为两颗 Intel Xeon Gold 6336Y（96 逻辑 CPU、439 GiB 可见内存、无 swap），kernel `6.12.0-211.73.1.el10_2.x86_64`，XFS。接口计数是 host-wide 观察，不是应用 payload 或跨机吞吐。

验证时 disk4 为 3.84 TB 总量、581,496,758,272 bytes used、3,257,383,636,992 bytes free。所有运行数据仍在 disk4；本报告不以 `/data1` 为用户工作区。

## 边界

- 只绑定 `f97823c`；任何后续代码变化或最终门禁都必须重新执行相应测试，不能直接沿用本报告。
- 是 1M 空文件 namespace，不是 1M 个数据对象或 1M 字节。
- Seed 是 setup-only，不是带持久化的 timed Create 吞吐。
- Lookup/Stat/List 是元数据读，不是数据读写；没有 1M Open、mutation、Sync 或随机 I/O 结论。
- Shared-host loopback，不是隔离峰值、网络分区或跨物理机吞吐。
- 不覆盖 RAID/EC、物理掉电、torn write、控制器缓存重排、跨机故障或旧版单 Writer 对照。
- `rss_peak_sum_bytes` 是阶段内全部采样进程的 RSS 峰值之和，不能归因给单个 server。

## 复算命令

```sh
PYTHONDONTWRITEBYTECODE=1 /opt/miniconda3/bin/python3 -B \
  /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-f97823c-qICTWvEZUl/audit/validate.py

sha256sum \
  /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-f97823c-qICTWvEZUl/cap1m/report.json \
  /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-f97823c-qICTWvEZUl/cap1m/summary.json \
  /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-f97823c-qICTWvEZUl/cap1m/summary.json.artifacts.json \
  /srv/compactfs-xfs/disk4/cpfs-mw-cap1m-f97823c-qICTWvEZUl/audit/verification.json
```

验证器会重新检查 source commit/tree、binary/client/runner SHA、1M 文件/0 目录、worker 汇总量、sidecar 身份、清理终态、端口和残留进程。重跑验证器会改写 `verification.json` 的时间戳与 SHA，因此资格文档使用的是上述已完成 run 的具体哈希。
