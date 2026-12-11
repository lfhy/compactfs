# Mixed auto all-target profile at `cb022d93`（2026-12-11）

本记录绑定 clean source commit
`cb022d93e818a3818124f7e699dea8e1807256fe` 与 runner 自建的唯一产品 ELF
`f7cdcd4baa5e2068fe0f1de3d21aa203d6a2c4bc16617838a29ac0a3b0b4fbd5`。
它是一轮受采样扰动的 same-host loopback 诊断，不是 A/B、正式性能、跨机、
物理掉电、torn-write 或 24h 资格。

## 1. 运行范围

命令由 `scripts/profile-multiwriter.py` 发起，实际 benchmark 参数保留在
`manifest.json`：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -u -B scripts/profile-multiwriter.py \
  --profile mixed \
  --source-root /root/compactfs \
  --build-binary \
  --meta-publish-close-coalesce-auto \
  --pprof-runtime \
  --mount-pprof-listen 127.0.0.1:39999 \
  --targets all \
  --cpu-trigger first-mixed-write \
  --runtime-trigger first-mixed-write-finish \
  --cpu-seconds 20 \
  --work-root /srv/compactfs-xfs/disk4 \
  --min-free-gib 100 \
  --max-total-hours 2 \
  --evidence-dir /srv/compactfs-xfs/disk4/mw-profile-auto-cb022d93-20261211
```

拓扑是一个 Gateway、独立 Auth、三个 weighted Raft Meta、三个独立 RF3 Data、
一个真实 kernel FUSE mount，以及同时运行的 24 个 SDK direct writer 和
8 个 FUSE POSIX writer。数据集为 10,000 个 4 KiB 文件；所有测试数据只写
`/srv/compactfs-xfs/disk4`。

## 2. 正确性与完整性

- benchmark `success=true`，整格 failures 为 0，10,000/10,000 全量读回。
- direct lane 7,500/7,500 成功，全部走 `combined` 且结果均为 `durable_closed`；
  `create_lease_fallback`、ordinary fallback 和 unknown 均为 0。
- FUSE lane 2,500/2,500 verified；38 次显式 Sync 后的 `close(2)` EINTR 均保留计数，
  后续内容读回完全一致。
- mixed 两 lane 共享启动标记并实际重叠；RF3 new-object checkpoint 为 20,000 个
  path，三份 Data 内容 SHA-256 一致。这只是 checkpoint 内容关联，不是每个成功
  写入的 receipt transcript。
- 41 个 owned process 全部退出，mount、端口和 writer 无残留。
- 42/42 pprof capture 完整且样本非零，其中 Meta 18、Data 18、mount 6。
  CPU 采集从真实 mixed start 后开始；heap/allocs/goroutine/mutex/block 在匹配的
  `mixed-write-n10000-d24-f8` finish 后开始。

## 3. 运行结果

- wall：`77.384118s`
- effective mixed window：`68.219223877s`
- stage throughput：`129.225 files/s`
- direct p50/p95/p99：`106371 / 153334 / 198680 us`
- FUSE p50/p95/p99：`88096 / 1190307 / 1332075 us`
- 合并 p99 为 `1222068 us`，但 direct/FUSE 是异构 lane，合并不用于单独归因。

保留文件：

| artifact | bytes | SHA-256 |
|---|---:|---|
| `benchmark-report.json` | 88,986 | `af999880bf77f3be3d61a8346b85496be21b8b92f2f49944627c7bc2dbc12102` |
| `benchmark-summary.json` | 43,395 | `efb7f6bab181a4efab75917c1a9e0537e3599a10767bfe52079ca0bf93f8218e` |
| `benchmark.stderr.log` | 1,245 | `d6e62c9fcadec9f6772462418517bbe667fe75f16703780e5932138308acb719` |

## 4. pprof 观察

Meta-1 是本次启动 leader。20 秒 CPU 窗口累计约 26.09 CPU-seconds
（约 130% 利用率），主要样本如下：

| 栈 | CPU |
|---|---:|
| Raft `applyCommitted` / `applyBatchLocked` | 5.15s / 5.00s |
| bbolt `DB.Update` | 4.80s |
| bbolt `Tx.Commit` | 3.99s |
| bbolt `fdatasync` | 2.70s |
| native WAL suffix apply | 2.40s |
| Raft peer replication | 2.50s |
| `RPCServer` writer | 2.65s |
| JSON `Unmarshal` / Marshal | 1.88s / 0.87s |
| RPC `readFrame` | 1.51s |
| GC background mark | 5.89s |

Meta-2/Meta-3 同时只有约 15.1 CPU-seconds，Data-1 约 6.31 CPU-seconds；mount
20 秒仅用约 0.48 CPU-seconds。因而本轮的 CPU 约束集中在 leader Meta 的共享
apply、bbolt 持久化和 JSON/RPC，而不是 mount CPU 或某个普通 Data 进程。

leader 的 20 秒 alloc profile 为 8.26 GiB，主要项包括：

- `encoding/json.Marshal` 0.96 GiB；
- bbolt page 读取与 node/put 分配；
- `io.ReadAll` 0.55 GiB；
- JSON Unmarshal/decode 状态及 `readFrame` 合计约 1.15 GiB cum；
- 单次 RPC deadline/value 包装和 websocket read/write timeout 的 context/timer
  分配可见；
- `readFrame` 中 `conn.Read` 约 780 MiB，JSON 解码约 325 MiB。

block profile 的 `metaFileGate.Do` 累计约 406.27s，但这是 32 个并发 caller 的
重叠阻塞累计，不是 wall sum。同一 gate 每轮最多合并 64 个 fresh admission；
`ViewBarrier`、具体文件操作和 Raft apply 仍在其后发生。mutex/block 总和非 wall
时间，不能据此直接改锁。

## 5. 下一步约束

这份 profile 支持先检查 RPC writer/read-frame 的重复 JSON 表示、上下文与复制，
以及 Authority apply/bbolt 的持久边界；它不证明任何一项是 wall 的主因。任何
优化必须：

1. 保持 wire、认证、RPC 限流、每命令 Apply/Sync、RF3、lease/fence/CAS 与
   `durable_closed` 边界不变；
2. 有字节级兼容、失败/超限/取消测试；
3. 做 crash-prefix 与全量读回，再做同 ELF 的对照测量；
4. 不为吞吐关闭 Sync、RF3 或 durability；
5. 默认化仍需跨 Client/FUSE、跨机和正式性能证据。

## 6. 证据目录

`/srv/compactfs-xfs/disk4/mw-profile-auto-cb022d93-20261211`

目录内 `manifest.json` 记录 runner/wrapper 版本、capture 完整性、命令、report/
summary/stderr SHA-256 和诊断边界；`profiles/` 保留全部 `.pprof`。原始证据位于
隔离 disk4，未写入也不读取 `/data1` 的用户负载。
