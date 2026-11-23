# Data PUT inventory 单次提交 A/B 记录（2026-11-23）

本记录比较同一 `smoke` 工作负载在 inventory 优化前后的真实三 Meta voter / RF3 Data 集群行为。结论是：**正确性保持，普通 PUT 的 inventory bbolt 同步提交从 2 次降为 1 次；但在 1,000 次、64 KiB 的端到端 smoke 中没有观测到可区分的吞吐收益，median data 阶段变化约为 -1.94% 到 +0.88%**。因此不能把该改动称为已验证的吞吐优化，也不能用 bbolt 事务数下降代替端到端收益。

## 基线

| 项目 | 优化前 | 优化后 |
|---|---|---|
| Source commit | `b5573c789bb78665e2ad702f80d0e331f69749df` | `5a604c48f95555a5f9f0c25fe23723c9e03b2539` |
| 产品源码差异 | 无 inventory 条件跳过 | `10fbaa0` 合入后的 inventory 单提交路径 |
| Product binary SHA-256 | `5c37f006bae15f72b232717b181c532dbc6a5eefa09f97d2528685eddb3f6db0` | `da3619d0ad2a61b98cabe1591fc0c02f8d42f22f8e49fa6828e7e0eabbd167da` |
| Go / CGO | go1.26.0 linux/amd64 / `CGO_ENABLED=0` | 同左 |
| Runner | `scripts/benchmark-multiwriter.py --profile smoke` | 同左 |
| 轮数 | 3 | 3 |
| 拓扑 | 同机 loopback、1 Gateway、独立 Auth、3 Meta voter、3 独立 RF3 Local Data、Gateway proxy | 同左 |
| 数据 | 1,000 × 64 KiB，raw，1 MiB chunk，backend sync | 同左 |

所有六个 run 均 `success=true`、`still_running_owned=[]`、benchmark 端口无残留监听；每个 run 使用新的随机 cluster/work 目录。产品二进制均在对应 clean source 下以 `CGO_ENABLED=0 GOWORK=off go build -trimpath` 构建，VCS revision 与 source 一致。

## 结果

数值为三轮 median；变化率为 `(after / before - 1)`，正数表示更高吞吐，负数表示更低。P50/P95/P99 为 stage 的聚合稀疏直方图上界，不是单个请求采样。

| Stage | 优化前 ops/s | 优化后 ops/s | 变化 | 优化前 MiB/s | 优化后 MiB/s | 优化前 P50/P95/P99 µs | 优化后 P50/P95/P99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| `seed-smoke-data`（1000 × 64 KiB） | 55.588 | 55.234 | -0.64% | 3.474 | 3.452 | 534213 / 555796 / 589815 | 534213 / 566912 / 601611 |
| `smoke-write-c1` | 48.870 | 49.149 | +0.57% | 3.054 | 3.072 | 20356 / 22034 / 22475 | 20356 / 22034 / 22475 |
| `smoke-write-c2` | 57.300 | 56.171 | -1.97% | 3.581 | 3.511 | 34745 / 37609 / 39911 | 35440 / 38362 / 40710 |
| `smoke-randomwrite-c2` | 71.538 | 70.741 | -1.11% | 4.471 | 4.421 | 27945 / 29655 / 30853 | 27945 / 30248 / 32741 |
| `smoke-append-c1` | 58.105 | 58.616 | +0.88% | 0.227 | 0.229 | 17033 / 19182 / 22034 | 17033 / 19182 / 21179 |
| `smoke-append-c2` | 61.482 | 61.302 | -0.29% | 0.240 | 0.239 | 32741 / 34745 / 36149 | 32741 / 34745 / 36149 |
| `smoke-chunkwrite-c2` | 42.730 | 41.901 | -1.94% | 42.730 | 41.901 | 37609 / 45846 / 45846 | 37609 / 47698 / 47698 |

三轮原始吞吐范围：

- `seed-smoke-data`：前 `55.153, 55.588, 55.703`；后 `54.714, 55.234, 55.409`。
- `write-c1`：前 `48.428, 48.870, 49.299`；后 `48.679, 49.149, 49.518`。
- `write-c2`：前 `55.492, 57.300, 57.452`；后 `56.117, 56.171, 57.247`。
- `randomwrite-c2`：前 `69.802, 71.538, 71.688`；后 `70.433, 70.741, 71.390`。
- `append-c1`：前 `57.928, 58.105, 58.385`；后 `58.220, 58.616, 58.901`。
- `append-c2`：前 `61.231, 61.482, 61.556`；后 `61.105, 61.302, 61.488`。
- `chunkwrite-c2`：前 `42.349, 42.730, 44.265`；后 `41.534, 41.901, 42.881`。

这些差异在共享主机、三组短运行的波动范围内，不能声称单一 inventory 改动造成了某个方向的性能变化。优化后 median stage CPU（采样进程总和）只在多数数据阶段小幅变化，例如 `seed-smoke-data` 60.05→59.52 CPU-s、`write-c1` 55.13→55.58 CPU-s、`write-c2` 56.22→56.02 CPU-s；这同样不是单 server 归因。原始 `report.json`/`summary.json` 包含每个 stage 的 CPU、RSS、GC、网络与写入字节字段。

## 正确性

- 六个 run 均 `success=true`，startup/benchmark/writer 进程收尾干净；所有 data payload 读回和 harness 内建 checks 均通过。
- `fs/cluster/data` 的产品测试使用真实 HTTP、`backend.Local` 和 bbolt，按 bbolt meta transaction ID 证明默认新对象、已存在对象、短 TTL、慢发布、失败/取消、重启和 GC 边界。
- 同一提交的目标测试结果：`go test ./fs/cluster/data -run 'TestPUT|TestPUTCancel' -count=3` 9.217s PASS；`go test ./fs/cluster/data` 4.301s PASS；race 5.515s PASS；placement/backup 3.040s/1.525s PASS；`go vet ./fs/cluster/data` PASS。
- 该 A/B 没有覆盖真实 SIGKILL、物理掉电、RAID/EC、跨物理主机或长时间负载；短 TTL/慢发布由真实 HTTP/Local/bbolt 加可控 backend 包装驱动，不等于生产故障注入。

## 证据文件

证据根：`/srv/compactfs-xfs/disk1/cpfs-data-inventory-ab-kDPtCl`

| Run | Report SHA-256 | Summary SHA-256 | Manifest SHA-256 |
|---|---|---|---|
| before1 | `35f65a1590bea68c5f3f8f6c384ccb7a27152c199e03de690bc2288d8febcbbe` | `c839a382a73c7938fa40e98b308055eb9d78d24c66dea2019c9b25807bce74af` | `987766e245bfad52e45da12f0cf8d89dd3955f7f841036c5cead181c9856adc6` |
| before2 | `a8b1e94c653cf1bd332f5bcbc132db208b9a878173bc4e8164093f9824acbdcd` | `5cee6c2ac3c08f03f1908d74f453f0aee8e4eb5d5ab8c1ccfddc5d0fe6ce99f5` | `5ca7ecb18bc55a42e95ae6a02444e52a364233d5739f9daef8012638aceed8e9` |
| before3 | `3469843491eb17885be1b61aa487c5443967d60b5229ef25f2869194a621bd2a` | `bdc0735f3d16afa044aa1dfbdeb02b7aa989b324da197c9d2de49f00ad335a1c` | `ab56353fea598b4fe45e122450385326ca2f8b9949bc1025fb1a8c7ea7342dd0` |
| after1 | `76b5358cb638b0feb4af4e2864f42e979d1ec3226aa19e0da258744989b3a45a` | `0f398288a1cca056717e2f480297e4e05b49a2aa770fac5b2802e8dfd2a5aee7` | `eb1808475ff05ad67c447a512cad41782d647baaf8288ddb93593eef038ec1a4` |
| after2 | `1852163bbeb0966f3f77fbddf92877506b292a280158ab9fbbb6fed3d46dbb75` | `4445c637465d92d1b93abf65a47309171189b39af57903354584e7b73cce8b2f` | `c9798543264a332df1bf9cb238753c1d9d0620146609087b2d42734edec03937` |
| after3 | `14aad069dc86f21e307cdd6ea8746af36f6a96ff40e59aa2c01b2410395c46fe` | `692d2f0a7cc5c709adb2c176f372d073570eaf2cd5872e62b20322e3392226dd` | `9b4addb373fe8a77b3b43de6ae6cc5fe6925a7afe66bd9c5df6083a106f55bdb` |

原始 work 目录由 harness 保留在本证据根下；运行结束后所有 owned 进程和动态端口均已清理。该目录不包含用户 `/data1` 数据。

## 解释边界

- 这是 smoke 级真实集群 A/B，不是 100k/1M 数据吞吐矩阵，也不是 Raft commit latency、fsync latency 或 server heap profile。
- 共享主机 loopback 的 host-wide 网络计数混入其它流量；loopback 还重复计算收发，不能作为应用 payload 吞吐。
- 三组运行的顺序为 before1–3、after1–3，没有交错随机化；结果只支持“未观察到明显提升”，不支持统计显著结论。
- 相同 source 的 cap1m 结果绑定 `f97823c`，本 A/B 绑定 `b5573c7` 与 `5a604c4`；不能把 1M metadata cap 性能与本次 1K×64 KiB data smoke 混为一体。
