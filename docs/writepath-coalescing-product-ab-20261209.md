# Scalar whole-file coalescing：产品路径 A/B（2026-12-09）

本记录把 `fs/cluster/files` 的 opt-in per-Client coalescer 接到产品配置后，第一次在
**真实产品进程与产品 SDK 路径**上做 A/B。它不重复此前同进程三 voter + 三
`backend.Local` fixture 的 2.07x 结果；fixture 数字不能直接当作产品吞吐。

## 1. 范围与源码

- `bb0613be` `feat(option): wire opt-in whole-file coalescing through remote storage`：
  `fs/option.RemoteConfig.WholeFileCoalesce`、`cmd/storage` flags/TOML、
  `clusterfs.Open` 在 `Dial` 后应用，peer 无 capability 时 `ENOTSUP` 并关闭 client。
- `a2942d41` / `07535540` / `2817e866`：`scripts/benchmark-multiwriter.py` 新增
  `--profile coalesce`，客户端同一进程内 N 个 goroutine 共享一个 Client，
  `-concurrency` 与 `-whole-file-coalesce-window-us/-max`。
- 本步不改服务端方法、wire、卷格式、capability、Sync/RF3/Lease/CAS 或
  `durable_closed`；窗口默认仍为 0（关闭）。

集群：同一宿主 loopback；一个 Gateway、三个 weighted Meta voter、三个 RF3 Data、
独立 Auth，全部为 `--build-binary` 从提交后干净源码构建的产品 ELF。写入经
`route=proxy`，4 KiB 唯一 body，每格 1,000 个新文件，写后全量读回。

## 2. 命令与隔离目录

```bash
python3 scripts/benchmark-multiwriter.py --profile coalesce \
  --work-root /srv/compactfs-xfs/disk4/coalesce-flat-20261209-off --build-binary

python3 scripts/benchmark-multiwriter.py --profile coalesce \
  --whole-file-coalesce-window-us 200 --whole-file-coalesce-max 8 \
  --work-root /srv/compactfs-xfs/disk4/coalesce-flat-20261209-on --build-binary
```

`coalesce` profile 自 `2817e866` 起把 1,000 个文件放在同一父目录（flat），因为服务端
batch 方法只接受单一 parent。目录分散（32 个 `prefix-wNN` 目录）与独立进程写入的
对照分别由 `07535540` 与 `a2942d41` 的 harness 产生，原始 report 保留：

```text
/srv/compactfs-xfs/disk4/coalesce-flat-20261209-{off,on}/cpfs-multiwriter-benchmark-*/report.json
/srv/compactfs-xfs/disk4/coalesce-thread-20261209-{off,on}/cpfs-multiwriter-benchmark-*/report.json
/srv/compactfs-xfs/disk4/coalesce-product-20261209-{off,on}/cpfs-multiwriter-benchmark-*/report.json
```

报告的 `ops_per_second` 按每格实际测量窗口计算；打印行里的 `wall` 含进程
连接/协调，二者不同，本文统一引用 report 的 ops/s 与 p50/p95/p99。

## 3. 共享父目录（flat）：唯一能形成组的形态

| threads | off files/s | on files/s | ratio | off p50 µs | on p50 µs | off p99 µs | on p99 µs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 110.54 | 96.83 | 0.88 | 8,688 | 9,979 | 19,566 | 21,602 |
| 2 | 149.83 | 127.06 | 0.85 | 12,909 | 15,428 | 27,397 | 30,248 |
| 4 | 158.86 | 168.75 | 1.06 | 24,327 | 22,924 | 54,790 | 43,201 |
| 8 | 160.73 | **218.47** | **1.36** | 46,763 | **34,064** | 118,605 | **59,306** |

每次 1,000 个文件全部 `durable_closed`、`rejected=0`、`unknown=0`、写后逐字节读回，
report `success=true`、`failures=0`。

解释：coalescer 只在 `(parent, generation)` 相同、且窗口内确实有并发 peer 时成组。
8 线程共享一个 Client 且同一 parent 时，控制面 create/prepare/publish 被 K≤8 合并，
吞吐 1.36x、p99 大约减半；但 1–2 线程时 200µs 等待无法被摊销，反而下降 12–15%。
4 线程已接近中性，说明产品路径还有 Gateway/上传/权威三段固定成本，不能把
in-process fixture 的 2.07x 外推为产品结论。

## 4. 目录分散（32 个 parent）

| threads | off files/s | on files/s | ratio | off p50 µs | on p50 µs |
| --- | --- | --- | --- | --- | --- |
| 1 | 105.41 | 91.14 | 0.86 | 9,039 | 10,590 |
| 2 | 145.87 | 103.08 | 0.71 | 13,167 | 19,182 |
| 4 | 155.88 | 104.70 | 0.67 | 23,850 | 37,609 |
| 8 | 157.56 | 111.20 | 0.71 | 44,065 | 72,294 |

这是重要的负结果：真实目录分散的 workload 几乎无法在同一窗口命中同一 parent，
lane 只增加排队与等待。后续若要用它，必须要么保证热点父目录，要么把 batch 协议
扩展为可跨 parent（需要新的服务端语义和崩溃前缀证明），不能靠调大窗口。

## 5. 独立 writer 进程（每进程一个 Client）

| threads | off files/s | on files/s | ratio |
| --- | --- | --- | --- |
| 1 | 108.19 | 92.72 | 0.86 |
| 2 | 146.08 | 133.96 | 0.92 |
| 4 | 156.60 | 150.00 | 0.96 |
| 8 | 152.72 | 153.98 | 1.01 |

每个 SDK 进程同一时刻只有一个 scalar 调用在飞，per-Client lane 永远没有 peer；
跨进程/跨 Client 聚合仍是 OPEN，不能把多进程并发写成 coalescing 的收益场景。

## 6. 10k 文件扩展（HEAD `40e724ab`）

将每 cell 扩到 10,000 个 4 KiB 新文件（`--coalesce-files 10000`，仍是
4 个 cell、共 40,000 次操作，未超过单矩阵 1M 上限），off 与 on 各自
使用 fresh cluster 和独立 work root：

- off：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-ibyc0a6t`
- on（window 200 µs，max 8）：`/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-4_nr71ks`

| threads | off files/s | on files/s | ratio | p99 off→on | wall off→on |
| ---: | ---: | ---: | ---: | --- | --- |
| 1 | 107.78 | 97.01 | 0.90 | 19.6→20.8 ms | 131.1→140.8 s |
| 2 | 142.48 | 127.25 | 0.89 | 29.7→30.2 ms | 94.5→103.0 s |
| 4 | 156.21 | 145.78 | 0.93 | 55.9→70.9 ms | 83.9→88.3 s |
| 8 | 159.72 | 207.30 | 1.30x | 116.3→89.9 ms | 77.7→63.4 s |

每个 cell 的 10,000 个文件都 `durable_closed`（off：combined 9,814–9,844，
create-lease fallback 156–186；on：每 cell combined 9,844、fallback 156），
`mapping_committed_close_pending`、`rejected`、`unknown` 均为 0，测窗后
逐文件读回 10,000/10,000、0 失败。off 的 leader 为 meta-1，on 为 meta-2，
都是合法选主；两者不是交错运行，不能把差异全部归因于窗口。

10k 的结论比 1k 更保守：只有 8 线程从聚合中获益（1.30x，p99 从 116 ms
降到 90 ms），1–4 线程反而慢 7–10%。默认继续关闭；若产品要启用，应只在
高并发、同父目录形态下显式开启。100k、跨 Client 聚合、32+ writer 尾延迟、
跨机和掉电仍未覆盖。

## 7. 结论与仍未闭合

- 默认继续关闭。1k 时 8 线程 1.36x、p99 约减半；10k 时只有 8 线程 1.30x
  （p99 116→90 ms），1–4 线程退化 7–10%，目录分散和独立 Client 也无收益。
- 真实 kernel FUSE 基线（`writepath-fuse-mount-baseline-20261209.md`）已证明
  分离的 Create→Write→Sync→Close 走 core 分块 `WriteAt`，现有 coalescer 根本
  不参与；要让挂载形态受益，下一刀是 FUSE 侧 deferred-create + first-window
  两阶段协议，并补未知 ACK、取消与崩溃前缀证明，而不是调大窗口。
- 仍未闭合：Afero/NBD 形态、100k、跨 Client/跨进程聚合、32+ 写者尾延迟、
  跨物理机、物理掉电、24h 与正式性能资格。

