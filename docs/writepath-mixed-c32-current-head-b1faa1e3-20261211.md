# Mixed direct+FUSE c32 adaptive publish-close A/B（HEAD `b1faa1e3`，2026-12-11）

本记录是同一物理宿主、loopback TCP、真实三 Meta + 三 RF3 Data 多进程的诊断结果，
不构成跨物理机、物理掉电、torn-write、24h 或正式性能资格。`/data1` 未触碰；
所有测试数据位于 `/srv/compactfs-xfs/disk4` 的隔离目录。

## 1. 结论

clean `b1faa1e3` 构建的同一产品 ELF 在 24 个独立 SDK writer 加 8 个独立 kernel-FUSE
writer（总并发 32）的 10,000×4 KiB mixed 形状上依次跑 `off/auto/auto/off`。四个
fresh 集群全部成功、全量读回，direct 端 7,500/7,500 为 `combined` 且
`durable_closed`，FUSE 端 2,500/2,500 读回，两 lane 的 measured window 重叠。

两格 auto 相对两格 off 的描述性 paired median：

- wall `90.805137 -> 75.903137 s`，约 `-16.411%`；
- shared effective window `81.881770 -> 66.912175 s`，约 `-18.282%`；
- stage throughput `110.1265 -> 131.7490 files/s`，约 `+19.634%`；
- direct p50/p95/p99 约下降 `26.022% / 46.455% / 43.781%`；
- FUSE p50/p95/p99 约下降 `0.501% / 37.327% / 44.397%`。

这次 FUSE p50 没有回退，但仍只是每臂两格、同宿主顺序 fresh-cluster 诊断；不能把
结果外推为随机化正式 A/B、所有工作负载或正式性能。产品默认继续 `off`。

## 2. 形状与边界

- one host、loopback TCP、一 Gateway、一 Auth、三 weighted Meta voters、三独立 RF3
  Data、一 kernel-FUSE mount；
- 每格 24 个独立 SDK writer 进程、8 个独立 FUSE POSIX writer 进程，共用同一 start
  marker；direct 分得 7,500 文件，FUSE 分得 2,500 文件；
- raw 4 KiB body、`sync-mode=backend`、`metadata-engine=bbolt`、无 cache/writeback；
- direct 路径：RF3 backend commit、explicit `File.Sync(true)`、`durable_closed`；
- FUSE 路径：`O_EXCL/Write/fsync/close`，measured window 后完整读回；
- 四格共 40,000 个逻辑文件完成记录，每格 10,000 条，均低于每个独立矩阵
  1,000,000 文件对象/操作记录上限；
- 同一代码路径的先前 `d39f806b` 形状为 wall `-15.356%`；本轮 current HEAD 的
  `-16.411%` 是同宿主 scoped 复现，不合并成新的正式重复次数。

## 3. Provenance 与环境

- source HEAD：`b1faa1e35e1edfc7d77a65eb43d0122c9c96e31f`，工作树 clean；
- product ELF：`83d54c4b3eac59e8dcd7bdc2e227f9708636ccbb5f688a67834a6c9fdda330fe`；
- module version：`v0.0.0-20261211032516-b1faa1e35e1e`；
- harness：`b0d46723b31d4742e154447b9ff75971bd0d2b66837442ace06350ae72be095e`；
- Go `go1.26.0 linux/amd64`，`CGO_ENABLED=0 GOWORK=off go build -trimpath`；
- AlmaLinux/linux-amd64，kernel `6.12.0-211.73.1.el10_2.x86_64`；
- 2 sockets / 96 logical CPUs，Intel Xeon Gold 6336Y @ 2.40GHz；
- 四格启动 load average 分别为 `4.49`、`11.63`、`9.02`、`16.28`；two auto cells
  不是选择更低负载窗口取得的；
- 证据根：
  `/srv/compactfs-xfs/disk4/mw-mixed-c32-b1faa1e3-20261211.fvCfys`。

## 4. 精确命令

```bash
EVIDENCE=/srv/compactfs-xfs/disk4/mw-mixed-c32-b1faa1e3-20261211.fvCfys
run=1
for mode in off auto auto off; do
  extra=()
  if [ "$mode" = auto ]; then
    extra=(--meta-publish-close-coalesce-auto)
  fi
  CGO_ENABLED=0 GOWORK=off PYTHONDONTWRITEBYTECODE=1 \
    python3 -u -B scripts/benchmark-multiwriter.py \
    --profile mixed \
    --mixed-files 10000 \
    --mixed-direct-writers 24 \
    --mixed-fuse-writers 8 \
    "${extra[@]}" \
    --build-binary \
    --binary "$EVIDENCE/bin/compactfs" \
    --work-root /srv/compactfs-xfs/disk4 \
    --report "$EVIDENCE/report-$run-$mode.json" \
    --summary-report "$EVIDENCE/summary-$run-$mode.json" \
    --min-free-gib 100 \
    --max-total-hours 2
  run=$((run + 1))
done
```

auto 两格各有三个 Meta startup argv 携带 `--publish-close-coalesce-auto`；off 两格
为零。四份 report 均记录 `git_status_clean=true`、同一 HEAD、同一 ELF SHA 和同一
tracked harness SHA。

## 5. 原始结果

| 格 | 模式 | wall s | effective s | stage files/s | direct p50/p95/p99 us | FUSE p50/p95/p99 us |
|---|---|---|---:|---:|---:|---:|---:|
| 1 | off | 90.549834 | 81.643587 | 110.436 | 140334 / 273442 / 349838 | 87555 / 1857261 / 2286923 |
| 2 | auto | 75.618501 | 66.542225 | 132.243 | 104086 / 144377 / 192537 | 86877 / 1168584 / 1291403 |
| 3 | auto | 76.187772 | 67.282125 | 131.255 | 104525 / 149869 / 199024 | 86960 / 1183047 / 1298650 |
| 4 | off | 91.060440 | 82.119953 | 109.817 | 141656 / 276085 / 346652 | 87158 / 1894964 / 2371194 |

paired median：

| 指标 | off | auto | 变化 |
|---|---:|---:|---:|
| wall | 90.805137 s | 75.903137 s | -16.411% |
| effective window | 81.881770 s | 66.912175 s | -18.282% |
| stage throughput | 110.1265 files/s | 131.7490 files/s | +19.634% |
| direct p50 | 140,995 us | 104,305.5 us | -26.022% |
| direct p95 | 274,763.5 us | 147,123 us | -46.455% |
| direct p99 | 348,245 us | 195,780.5 us | -43.781% |
| FUSE p50 | 87,356.5 us | 86,918.5 us | -0.501% |
| FUSE p95 | 1,876,112.5 us | 1,175,815.5 us | -37.327% |
| FUSE p99 | 2,329,058.5 us | 1,295,026.5 us | -44.397% |

这是两格对两格的描述性配对，不是随机化重复实验、置信区间或正式性能资格。

## 6. 完整性与清理

四格全部满足：

- `success=true`、`error=null`，stage `failures=0`；
- `requested=10,000`、`successes=10,000`、`verified_operations=10,000`；
- direct `7,500/7,500` 全部 `combined` + `durable_closed`；
- FUSE `2,500/2,500` 全量读回；
- shared start 已记录且 `mixed_lane_overlap=true`；
- 三 Data 新增 `20,000` 个 RF3 object path，逐对象 SHA-256 一致；
- 每格 `41` 个 owned process 全部退出，`still_running_owned=[]`；
- mount、进程和 owned port 在结束后不存在；
- 同一 clean source、同一 runner-built ELF、同一 harness。

RF3 是 path-set difference 与正文 SHA 内容关联，不是逐成功写的 API receipt transcript。

## 7. 证据 SHA-256

| 文件 | SHA-256 |
|---|---|
| product ELF | `83d54c4b3eac59e8dcd7bdc2e227f9708636ccbb5f688a67834a6c9fdda330fe` |
| run-1-off.log | `4b50c7cecb9a1209c37d7d13a9f3bb5dd87a11d605146bbbc3cf5e9f51591786` |
| run-2-auto.log | `676ee763d73bc96933a50c5b29b16aedd930e59368e2cefc621f62241d8dcb47` |
| run-3-auto.log | `a8543c0c14c90347a9ac390c048d72fad3461030228dc0422780ff1a4dc81f97` |
| run-4-off.log | `1dec0d4416d6fbd151229d2c5d7a3490541c201d65dfef318b866ad44c11cd0c` |
| report-1-off | `b160b62db443d4ce8e72d5af8360631b7743fe2eaa40d5c33cd8268e0fc8068b` |
| report-2-auto | `7cef2e16cea196fb479810e2a97b42e39a847510c614d0b5277cf544119151df` |
| report-3-auto | `6b0553f08000c278adc218642f2d2fe5bf25259a044a39d0c6b0cd9dc4e8be00` |
| report-4-off | `2f82830155258d3ddc4ae82528e715524f1a47a816845c40abb64f4bab58e42c` |
| summary-1-off | `b295b6b66fae7eabfa1d2cbc707566823b8cc51d03dafb917c087fcc9ebadd2a` |
| summary-2-auto | `d60565a0bd65f6d273c768a5318ae919253cfe909efb41a3ed0561c2bfa90839` |
| summary-3-auto | `7e2137c13826af7b67cc1bdd3a0afe6f2b35baf233503e429efba8616f6581c0` |
| summary-4-off | `741a7849f3b26645b7a7e7199a03d822fa38a4e56a1bd22e37831d3012314b5c` |

## 8. 决策与仍未闭合

- `PublishCloseCoalesceAuto` 默认继续 `false`；本结果支持在 mixed/direct+FUSE
  高并发、独立 session 重叠的部署中显式开启并自行验收。
- 每臂仅两格、同宿主顺序执行，不能宣称随机化重复、置信区间或正式性能。
- 仍 OPEN：stage-finish 对齐的 current-HEAD c32 profile、100k/1M 写路径矩阵、
  跨 Client/进程/FUSE 扩展、跨物理机、物理掉电、torn-write、24h、生产默认切换。
