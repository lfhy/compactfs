# Mixed direct+FUSE 下的 adaptive publish-close A/B（HEAD `d39f806b`，2026-12-11）

本记录是同一物理宿主、loopback TCP、真实产品多进程的诊断结果，不构成跨物理机、
物理掉电、torn-write、24h 或正式性能资格。`/data1` 未触碰；数据全部位于
`/srv/compactfs-xfs/disk4` 的隔离目录。

## 1. 结论

在 24 个独立 SDK writer 与 8 个独立 kernel-FUSE writer 同时写 10,000×4 KiB 的
mixed 形状上，default-off adaptive publish-close 的两个 auto 格均完成全量读回，
且相对两侧 off 格：

- wall 中位 `89.701254 -> 75.927164 s`，约 `-15.356%`；
- effective window `81.029945 -> 67.090060 s`，约 `-17.203%`；
- stage throughput `111.4815 -> 131.7050 files/s`，约 `+18.141%`；
- direct p50/p95/p99 中位分别约下降 `24.934% / 44.847% / 42.461%`；
- FUSE p95/p99 中位分别约下降 `37.243% / 45.554%`。

FUSE p50 中位从 `86,267.5 us` 变为 `87,600.5 us`，约 `+1.545%`。这不是完全
无回归的证明；两格 auto 仍保留为经 mixed 形状验证的 opt-in，产品默认继续
off。不得把本结果外推成跨机、掉电或正式性能。

## 2. 根因与实验

clean `a22e7d1f` 的 all-target pprof 把长尾定位到共享 Meta ordered apply 与本地
bbolt 持久化，而不是 mount CPU 或单个 mount 锁。现有 server publish-close
adaptive scheduler 已在 writepath 上验证，但 benchmark 原先只给 writepath 的
Meta 传参数。

本步先在 `d39f806b` 把同一 default-off 调度器接到 mixed 的每个 Meta，并记录
实际 off/auto 状态。产品代码、卷格式、RF3、Sync、lease/fence/CAS 和
`durable_closed` 边界均未改变。

## 3. 环境与 provenance

- source HEAD：`d39f806b1b6587d5261b9efae920b6417d44c76f`，工作树 clean；
- runner-built product ELF：`cc4e42ca4cd02c019140f01422fda3308c1c3e5b406db5cd39ff06ba8d3b8ee9`；
- harness：`b0d46723b31d4742e154447b9ff75971bd0d2b66837442ace06350ae72be095e`；
- Go `go1.26.0 linux/amd64`，`CGO_ENABLED=0`、`GOWORK=off`、`go build -trimpath`；
- AlmaLinux/linux-amd64，kernel `6.12.0-211.73.1.el10_2.x86_64`；
- 2 sockets / 96 logical CPUs，Intel Xeon Gold 6336Y @ 2.40GHz；
- one host、loopback TCP、一 Gateway、一 Auth、三 weighted Meta voters、
  三独立 RF3 Data、一 kernel-FUSE mount、32 independent writers；
- 数据根：`/srv/compactfs-xfs/disk4/compactfs-mixed-pubclose-8F46aQJs`；
- 四格均 fresh work root，属性为 `raw`、4 KiB body、`sync-mode=backend`；
- 总操作记录：4 × 10,000 = 40,000，低于每个独立矩阵 1,000,000 的上限。

报告记录的启动 load average 依次为 `4.53`、`10.60`、`11.62`、`11.07`。
两个 auto 格不是在更低负载窗口取得的。

## 4. 精确命令

```bash
EVIDENCE=/srv/compactfs-xfs/disk4/compactfs-mixed-pubclose-8F46aQJs
run=1
for mode in off auto auto off; do
  extra=""
  if [ "$mode" = auto ]; then extra="--meta-publish-close-coalesce-auto"; fi
  CGO_ENABLED=0 GOWORK=off PYTHONDONTWRITEBYTECODE=1 \
    python3 -u -B scripts/benchmark-multiwriter.py \
    --profile mixed \
    --mixed-files 10000 \
    --mixed-direct-writers 24 \
    --mixed-fuse-writers 8 \
    $extra \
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

报告中 auto 两格均有精确的三个 Meta startup argv 携带
`--publish-close-coalesce-auto`；off 两格为零。所有报告都记录 clean source、
runner-built ELF 和 `meta_publish_close_coalesce.mode`。

## 5. 原始结果

| 格 | 模式 | wall s | effective s | stage files/s | direct p50/p95/p99 us | FUSE p50/p95/p99 us |
|---|---|---|---:|---:|---:|---:|---:|
| 1 | off | 89.746772 | 80.954003 | 111.425 | 138804 / 267143 / 340593 | 86492 / 1887843 / 2405115 |
| 2 | auto | 75.811862 | 66.904369 | 131.905 | 104089 / 148251 / 205161 | 87273 / 1179408 / 1313147 |
| 3 | auto | 76.042465 | 67.275750 | 131.505 | 104951 / 148088 / 193750 | 87928 / 1194700 / 1317038 |
| 4 | off | 89.655736 | 81.105886 | 111.538 | 139670 / 270160 / 352699 | 86043 / 1895204 / 2425664 |

paired median：

| 指标 | off | auto | 变化 |
|---|---:|---:|---:|
| wall | 89.701254 s | 75.927164 s | -15.356% |
| effective window | 81.029945 s | 67.090060 s | -17.203% |
| stage throughput | 111.4815 files/s | 131.7050 files/s | +18.141% |
| direct p50 | 139,237 us | 104,520 us | -24.934% |
| direct p95 | 268,651.5 us | 148,169.5 us | -44.847% |
| direct p99 | 346,646 us | 199,455.5 us | -42.461% |
| FUSE p50 | 86,267.5 us | 87,600.5 us | +1.545% |
| FUSE p95 | 1,891,523.5 us | 1,187,054 us | -37.243% |
| FUSE p99 | 2,415,389.5 us | 1,315,092.5 us | -45.554% |

这是两格对两格的描述性配对，不是随机化重复实验或置信区间估计。

## 6. 完整性与清理

四格全部满足：

- `success=true`、`error=null`、stage `failures=0`；
- `requested=10,000`、`successes=10,000`、`verified_operations=10,000`；
- direct `7,500/7,500`，全部 `combined` + `durable_closed`；
- FUSE `2,500/2,500` readback；
- shared start 与 `mixed_lane_overlap=true`；
- 三 Data 新增 `20,000` 个 RF3 object path，逐对象 SHA-256 一致；
- 每格 41 个 owned process 全部退出，`still_running_owned=[]`；
- mount、进程和记录端口在结束后不存在；
- 同一 ELF SHA、同一 clean source HEAD。

RF3 是路径集与正文 SHA 的内容关联检查，不是逐成功写的一对一后端 receipt。

## 7. 证据 SHA-256

| 文件 | SHA-256 |
|---|---|
| report-1-off | `923768ea96302a2ea81e48c04acc68dd1f19ec194ae4b4a194ca4233673e871a` |
| report-2-auto | `4ce86c94c898e313381e4bb3c76be91803950405cf59681a002da72232660253` |
| report-3-auto | `3c05d62c09ded13f490abba32f9319a7c58ec3b7debbc3f02c9b54246725db61` |
| report-4-off | `24e89debae7ad0a08b5bf539336043e6b34702db6323bc716f06ef7de93b8b55` |
| summary-1-off | `c668271183e66f2f5b2831863885c0c9995aad93772e639e9a8c80aa9ca0b9ae` |
| summary-2-auto | `b21e12904426432ac45cb4b98056c9044f724ad15f1eb0defd404b626936734e` |
| summary-3-auto | `7491c37aefb6f32766a247646b801ceb6d3d990ea608de10a4692018bae8cb70` |
| summary-4-off | `d79c2e09f13dcb59331c398afec3fc8661ddbef26ff37d9b439822369de63f0a` |

## 8. 决策与仍未闭合

- `PublishCloseCoalesceAuto` 默认继续 `false`；本结果支持在 mixed/direct+FUSE
  高并发且独立 session 重叠的部署中显式开启并自行验收。
- FUSE p50 的 `+1.545%` 与每臂仅两格意味着不能宣称所有延迟分位均改善。
- 仍 OPEN：随机化/更多重复、跨 Client/FUSE 与 32+ writer 长尾、100k/1M 性能矩阵、
  跨物理机、物理掉电、torn-write、24h、正式性能、生产默认切换。
