2026-11-26 元数据勘误：本报告保留的 current raw/summary 权重误报已逐 startup 配置核实，实际 Meta 为等权 `[1,1,1]`、优先级 `[100,80,60]`。历史数值与原件不改；先前拓扑元数据完整资格撤回，旧 verifier PASS 不证明真实配置权重，新版拒绝该误报。见[勘误与范围](benchmark-topology-reporting-20261126.md)。

# 旧单 Writer / 分布式 c=1 正式对比（dcdfbae，3×2）

本轮预先声明的 **3 轮 × 1k/10k** 真实同机对比通过独立严格验证器：producer exit 0，verifier
exit 0、`status=pass`、`success=true`、`proof_qualified=true`、`runtime_probe_qualified=true`，
失败与 provenance degraded 项均为空。运行耗时 2477.817 秒（约 41 分 18 秒）。

通过的是该矩阵的来源、正确性、数值链与清理资格；性能差距仍未解决。10k 的 current `write`
中位数为 91.898 operations/s，legacy 为 2250.352 operations/s；current P50 10802 us、legacy
438.809 us。两侧分别是旧版单进程 Afero/Local 与三 weighted Meta + 三 RF3 Data 的分布式 SDK c=1
完整确认路径，不将这一比率解释为某个算法的速度或独立 Raft 成本。

本次未修改产品、脚本或默认矩阵，默认 3×(1k,10k,100k) 保留；该运行显式声明 `--rounds 3
--scales 1000,10000` 并由同一 detached current checkout 的协调器执行。历史
[3×3 INCOMPLETE](old-singlewriter-formal-3x3-incomplete-20261123.md) 原样保留，本轮不提供
100k/1M 对照、多 Writer 扩展性、跨机、RAID/EC、分区、物理掉电或生产切换资格。

Current `dcdfbae97b293019c1794030082e45b0ec6c6485` / tree `ccc92a21b928fff008450a0802844b5b1c2ace78`; legacy `f761ef6e81df0251e7d88975bea052b35d62916c` / tree `12c5a669cb345c45d94996a6805a4b35e434297f`.

3 rounds × [1,000, 10,000]; expected 12 raw reports. Observed 12. Current 27 stages = 15 setup + 12 measured; legacy 16 = 5 setup + 11 measured. 11 paired actions; current lookup is separate. Workload records (non-list operations + list page records): 896301; raw operations-field sum with mixed units: 962403. Entries are not added to workload records.

Ratios are current/legacy. Throughput is operations/s except list entries/s. List latency is microseconds/page; other latency microseconds/operation. Medians are computed across round-level values, not pooled operation samples. Legacy uses exact nearest-rank percentiles; current uses sparse-histogram upper bounds (about 2% bucket width above 20us).

## exact recorded workload counts

| Variant/stage kind | Non-list workload ops | List entries | List page/latency records | Workload records (non-list + pages) | Raw operations-field sum (mixed units) |
|---|---:|---:|---:|---:|---:|
| legacy/setup | 34563 | 0 | 0 | 34563 | 34563 |
| legacy/measured | 330000 | 33000 | 132 | 330132 | 363000 |
| current/setup | 168456 | 384 | 12 | 168468 | 168840 |
| current/measured | 363000 | 33000 | 138 | 363138 | 396000 |

All 12 raw reports exist and the recorded workload count is below 1,000,000. These are declared client workload records, not a count of underlying RPCs, retries, implicit untimed actions, or host physical files. Each list page is one latency/operation record; its returned entries are a separate quantity.

## n=1000 paired medians

| Action | Legacy throughput | Current throughput | C/L | Legacy p50/p95/p99 us | Current p50/p95/p99 us |
|---|---:|---:|---:|---:|---:|
| create (operations/s) | 15677.275 | 672.146 | 0.043 | 52.713/128.715/220.527 | 1462.000/1782.000/2260.000 |
| stat (operations/s) | 931052.751 | 1756.134 | 0.002 | 0.768/0.868/1.093 | 566.000/600.000/891.000 |
| open (operations/s) | 539421.460 | 1017.651 | 0.002 | 1.474/1.810/1.937 | 984.000/1044.000/1491.000 |
| list (entries/s) | 3553635.013 | 75229.357 | 0.021 | 69.365/81.982/81.982 | 3358.000/3426.000/3426.000 |
| random_read (operations/s) | 77832.877 | 328.539 | 0.004 | 10.494/11.821/17.226 | 3042.000/3358.000/3935.000 |
| random_write (operations/s) | 1932.306 | 105.956 | 0.055 | 417.351/901.277/1125.153 | 9404.000/10382.000/11238.000 |
| append (operations/s) | 1852.579 | 89.167 | 0.048 | 476.297/942.258/1159.492 | 11238.000/12165.000/12656.000 |
| sync (operations/s) | 392156.401 | 781.751 | 0.002 | 2.107/2.515/5.310 | 1273.000/1351.000/1854.000 |
| write (operations/s) | 2319.046 | 97.375 | 0.042 | 375.608/632.057/792.276 | 10179.000/11692.000/12909.000 |
| rename (operations/s) | 282804.550 | 679.437 | 0.002 | 2.197/3.610/6.271 | 1462.000/1747.000/2260.000 |
| delete (operations/s) | 587242.164 | 699.459 | 0.001 | 1.290/1.888/2.655 | 1405.000/1713.000/2260.000 |

Current-only lookup: 3500.079 operations/s; p50/p95/p99 283.000/306.000/455.000 us; 3 rounds observed. No legacy ratio.

## n=10000 paired medians

| Action | Legacy throughput | Current throughput | C/L | Legacy p50/p95/p99 us | Current p50/p95/p99 us |
|---|---:|---:|---:|---:|---:|
| create (operations/s) | 14038.011 | 648.698 | 0.046 | 59.981/137.227/242.888 | 1521.000/1782.000/2596.000 |
| stat (operations/s) | 918999.140 | 1735.014 | 0.002 | 0.787/0.872/1.158 | 577.000/600.000/874.000 |
| open (operations/s) | 517997.835 | 984.194 | 0.002 | 1.520/1.895/2.177 | 1004.000/1065.000/1491.000 |
| list (entries/s) | 2770946.625 | 76793.429 | 0.028 | 75.965/121.380/223.185 | 3293.000/3494.000/4176.000 |
| random_read (operations/s) | 73027.934 | 298.484 | 0.004 | 11.343/12.762/16.974 | 3358.000/3564.000/4702.000 |
| random_write (operations/s) | 1894.714 | 98.501 | 0.052 | 464.871/869.592/1043.308 | 9979.000/11692.000/14829.000 |
| append (operations/s) | 1846.580 | 82.614 | 0.045 | 512.113/884.382/1038.739 | 11926.000/13431.000/17721.000 |
| sync (operations/s) | 359093.698 | 714.300 | 0.002 | 2.120/5.322/6.251 | 1378.000/1462.000/1929.000 |
| write (operations/s) | 2250.352 | 91.898 | 0.041 | 438.809/633.103/741.638 | 10802.000/12408.000/17033.000 |
| rename (operations/s) | 297575.580 | 651.481 | 0.002 | 2.232/3.461/5.979 | 1521.000/1747.000/2648.000 |
| delete (operations/s) | 474339.896 | 677.212 | 0.001 | 1.388/2.195/4.952 | 1462.000/1747.000/2447.000 |

Current-only lookup: 3397.090 operations/s; p50/p95/p99 294.000/319.000/429.000 us; 3 rounds observed. No legacy ratio.

## resource observations

Legacy CPU is whole-process before/after user+system seconds; RSS is process high-water bytes; GC count/pause are cumulative after observations. Current live CPU/I/O are stage-window owned-process deltas; RSS is the sum of per-PID sampled peaks, not a simultaneous peak. SDK writer_go CPU/GC/RSS are cumulative per fresh worker process and overlap live-process metrics: do not add them. Server Go GC is not exposed. Resource scopes differ; no old/current resource ratios.

| Scale/action | Live CPU s | RSS peak sum bytes | Read/write bytes | Writer CPU s | Writer RSS bytes | Writer GC count/pause ns |
|---|---:|---:|---:|---:|---:|---:|
| 1000/create | 2.750 | 306831360.000 | 0.000/578555904.000 | 0.088 | 63049728.000 | 1.000/21456.000 |
| 10000/create | 28.970 | 401125376.000 | 0.000/6216462336.000 | 0.760 | 62566400.000 | 13.000/380696.000 |
| 1000/stat | 0.960 | 304201728.000 | 0.000/4096.000 | 0.135 | 63049728.000 | 2.000/71027.000 |
| 10000/stat | 9.680 | 331976704.000 | 0.000/0.000 | 1.316 | 61845504.000 | 27.000/841695.000 |
| 1000/open | 1.600 | 303411200.000 | 0.000/4096.000 | 0.198 | 63049728.000 | 4.000/105799.000 |
| 10000/open | 16.520 | 331190272.000 | 0.000/4096.000 | 1.920 | 61845504.000 | 40.000/1197935.000 |
| 1000/list | 0.010 | 298463232.000 | 0.000/0.000 | 0.013 | 63049728.000 | 0.000/0.000 |
| 10000/list | 0.100 | 327024640.000 | 0.000/0.000 | 0.076 | 61845504.000 | 2.000/52719.000 |
| 1000/random_read | 4.650 | 311824384.000 | 0.000/0.000 | 0.554 | 63049728.000 | 16.000/501782.000 |
| 10000/random_read | 51.290 | 616366080.000 | 0.000/0.000 | 5.362 | 62566400.000 | 163.000/5622576.000 |
| 1000/random_write | 17.440 | 359567360.000 | 0.000/2189709312.000 | 1.170 | 63049728.000 | 32.000/1133480.000 |
| 10000/random_write | 189.230 | 1140441088.000 | 0.000/22371221504.000 | 11.408 | 62566400.000 | 320.000/12689664.000 |
| 1000/append | 20.000 | 382881792.000 | 0.000/2188713984.000 | 1.447 | 63049728.000 | 42.000/1487235.000 |
| 10000/append | 219.900 | 885145600.000 | 0.000/22537961472.000 | 14.520 | 62566400.000 | 422.000/18482168.000 |
| 1000/sync | 2.080 | 302120960.000 | 0.000/0.000 | 0.261 | 63049728.000 | 5.000/136822.000 |
| 10000/sync | 22.640 | 884547584.000 | 0.000/0.000 | 2.395 | 62566400.000 | 53.000/1315994.000 |
| 1000/write | 19.410 | 368160768.000 | 0.000/2695073792.000 | 1.102 | 63049728.000 | 30.000/1101327.000 |
| 10000/write | 207.030 | 1618100224.000 | 0.000/28542062592.000 | 11.077 | 62566400.000 | 304.000/14045222.000 |
| 1000/rename | 2.710 | 313241600.000 | 0.000/590278656.000 | 0.085 | 63049728.000 | 1.000/17385.000 |
| 10000/rename | 29.640 | 476127232.000 | 0.000/6490824704.000 | 0.766 | 62566400.000 | 13.000/492912.000 |
| 1000/delete | 2.550 | 309485568.000 | 0.000/569475072.000 | 0.080 | 63049728.000 | 1.000/14105.000 |
| 10000/delete | 27.760 | 484802560.000 | 0.000/6161571840.000 | 0.750 | 62566400.000 | 13.000/458902.000 |
| 1000/lookup (current-only) | 0.470 | 301842432.000 | 0.000/0.000 | 0.072 | 63049728.000 | 1.000/22452.000 |
| 10000/lookup (current-only) | 4.950 | 331976704.000 | 0.000/0.000 | 0.659 | 61845504.000 | 13.000/412622.000 |

Legacy whole-process observations by round are retained in the adjacent reviewed JSON; they include setup/verification and cannot be paired with current per-stage samples.

| Scale | Legacy process CPU s median | Legacy RSS high-water bytes median | Legacy GC count/pause ns medians |
|---|---:|---:|---:|
| 1000 | 1.747 | 40861696.000 | 311.000/6710703.000 |
| 10000 | 17.698 | 81526784.000 | 1023.000/25157017.000 |

## disk and limits

| Scale | Legacy apparent/allocated bytes | Current Data apparent/allocated bytes | Legacy files/dirs | Current objects |
|---|---:|---:|---:|---:|
| 1000 | 18456576.000/21233664.000 | 56558496.000/113737728.000 | 4001.000/4149.000 | 24768.000 |
| 10000 | 182468608.000/212021248.000 | 550658496.000/1109065728.000 | 40001.000/30270.000 | 240768.000 |

Legacy is the final full bbolt+Local volume with data/written namespaces; current is only three RF3 Data object roots at the unique legacy-equivalent checkpoint, retaining immutable overwrite/append versions and excluding Meta bbolt/WAL, inventory, logs and source. Physical-use ratio is suppressed. Host page caches were not dropped; loopback network counters are host-wide and are not application throughput.

The host was not CPU-exclusive: this task prepared scratch test source and performed bounded read-only inspection during measurement, while no task-owned build/test/benchmark overlapped the formal run. Existing host workloads remained. Same-host native Afero versus 3-Meta/3-Data distributed SDK c=1 is an end-to-end architecture comparison with different confirmation boundaries and RPC granularity. It does not isolate Raft/fencing cost or qualify cross-host throughput, partitions, RAID/EC, distributed GC, or physical power-loss durability.


## 证据、环境和复现

[公开精简 JSON](old-singlewriter-dcdfbae-qualification-20261126.json) 保留每轮吞吐、P50/P95/P99、
中位数、比率、资源 scope 和原始报告 SHA 链；它不是原始报告的替代品。完整隔离根为：
`/srv/compactfs-xfs/disk4/cpfs-oldcmp-formal-20261126.oqils7n1`，实际 run root 为其下
`work/cpfs-oldcmp-az_yrbro`。六份 current work 与 client ELF 均保留；凭据和带身份日志只留隔离根。
全部运行数据位于 disk4，未触碰 `/data1`、用户 bridge 或服务。主机使用 Linux/XFS，进程按配置
固定 GOMAXPROCS=2、GOGC=200，CGO_ENABLED=0、GOWORK=off；CPU/内核/Go 观察保留在 JSON。
这是共享主机 loopback 环境，未清理宿主页缓存。

独立重算直接从 12 份 raw 重建并核对全部 public round、22 条配对聚合、2 条 current-only lookup、
资源和磁盘字段；最终严格验证器另外检查完整来源、ELF、纳秒配对时间窗、保留目录和实际运行时残留。
六份 current raw 的 `still_running_owned=[]`；最终内核检查 48 个 product server PID/starttime 和
48 个监听端口均无残留，run root 无存活 argv 引用和挂载。该检查不启动产品，也不是跨机独立审计。

| 证据 | SHA-256 |
| --- | --- |
| 完整 comparison.json | `e712c82eda99c7b7751a1dd5b0fd123e7c56dcac6db03cb622d50d69bd77a851` |
| 严格 verification.json | `00a71716d23a2a4f4f373e2d7612065b4f39518f7393f815aef2f767818d3319` |
| 独立 final-recomputed.json | `513e6e44defeed8eabfd240fc7c16e0cbb1ee41b154508d104bd3e9a778892c2` |
| 公开精简 JSON | `3d882efceca0c5e83776f5c5135fb25f9bd46479020cbc0fe233b30ac518cbb5` |

精确 argv/环境与启动前 expected commit/tree 在 `execution.json`、`launch-identity.json`，
两个 clean detached checkout 在 `source-current`/`source-legacy`；协调器及 verifier 的原始 stdout
在 `producer.log`/`verifier.log`，退出状态在同名 `*-exit.json`。`report-draft` 的原始提取器和草稿
继续保留 DRAFT 标记，公开文件经本步复核后单独发布，未改写原始证据。

复核命令（当前期望值来自启动前记录，未从待验报告反取）：

```bash
CGO_ENABLED=0 GOWORK=off PYTHONDONTWRITEBYTECODE=1 \
python3 -B "$FORMAL_ROOT/source-current/scripts/verify-old-singlewriter-formal.py" \
  --report "$FORMAL_ROOT/comparison.json" \
  --run-root "$FORMAL_ROOT/work/cpfs-oldcmp-az_yrbro" \
  --expected-current-commit dcdfbae97b293019c1794030082e45b0ec6c6485 \
  --expected-current-tree ccc92a21b928fff008450a0802844b5b1c2ace78 \
  --keep-current-work
```

本报告提交前全仓纯 Go `go test ./... -count=1`、`go vet ./...` 和
`go build -trimpath -o bin/compactfs .` 以及本地链接/JSON/差异检查均通过。代码与卷格式没有变更。

下一步先完成保留原 live plan 的 HashiCorp native admission 回归，再继续减少写路径的重复解析和
控制 RPC。现有单次小写仍有 create、lease acquire、placement publish、namespace commit 和异步
lease release 等串行 Authority 命令，不能删除 Sync、quorum、RF3 或提前 ACK 来缩小本表差距。
