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

## 6. 结论与仍未闭合

- 默认继续关闭。产品路径只在“同一 Client、同一父目录、≥4 并发写者”时看到收益
  （8 线程 1.36x，p99 约减半）；1–2 并发和目录分散都会退化。
- 下一刀若要默认开启，必须先在真实 FUSE/Afero 挂载（多应用进程经同一 mount
  进程的单 Client）上做同样的 off/on A/B，并给出热点目录假设与队列/窗口策略；
  不能用本文件的 SDK 线程模型代替挂载证据。
- 仍未闭合：真实 FUSE/Afero/NBD 挂载 A/B、10k/100k、跨 Client/跨进程聚合、
  32+ 写者尾延迟、跨物理机、物理掉电、24h 与正式性能资格。

