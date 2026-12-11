# Canonical RPC frame fast path mixed c32 A/B（HEAD `9748bac5`，2026-12-11）

本记录是同一物理宿主、loopback TCP、真实三 Meta + 三 RF3 Data 多进程的诊断 A/B，
只比较 `364770c0` 与 `9748bac5`。它不构成跨物理机、物理掉电、torn-write、24h
或正式性能资格。`/data1` 未触碰；所有测试数据位于 `/srv/compactfs-xfs/disk4`。

## 1. 结论

四格顺序为 old/new/new/old，每格使用 fresh 集群、runner 构建的 exact ELF，形状为
24 个独立 SDK writer 加 8 个独立 kernel-FUSE writer、10,000×4 KiB。全部四格
success、0 failure、10,000/10,000 全量读回，direct 7,500/7,500 为 `combined` 且
`durable_closed`，FUSE 2,500/2,500 读回，lane measured window 重叠。

两格 old 与两格 new 的描述性 paired median：

- wall `76.201804 -> 74.244987 s`，约 `-2.568%`；
- shared effective window `67.446984 -> 65.638420 s`，约 `-2.681%`；
- stage throughput `148.2648 -> 152.3500 files/s`，约 `+2.755%`；
- direct p50/p95/p99 约下降 `2.595% / 2.528% / 2.182%`；
- FUSE p50/p95/p99 约下降 `2.730% / 0.666% / 1.161%`。

这组结果没有观察到回退，因此保留 canonical-frame 快路径。收益较小，且每臂只有
两格、同宿主顺序执行，只能作为 scoped 诊断，不能当作随机化重复实验、置信区间、
跨机或正式性能结论。

## 2. 代码差异与语义边界

- old：`364770c0eccd1950f094cf0ad5f8c9de09a36d9b`；
- new：`9748bac52d43a4339bf3bb7690f3b6188e0e5809`；
- 两提交间产品差异位于 `fs/cluster/rpc.go` 及其测试：仅对私有队列中已由
  `json.Marshal` 成功产生、且通过 canonical 形状证明的 payload 直接写出与
  `rpcFrame` 相同字段顺序的 frame；其它全部 payload 回退原 `encoding/json`。
- frame 字节、HMAC、大小预检、payload 校验、顺序 ack、取消与错误路径未变；
- 四个 cell 都启用既有 `--meta-publish-close-coalesce-auto`，两臂完全相同。

## 3. 环境与 provenance

- one host、loopback TCP、一 Gateway、一 Auth、三 weighted Meta voters、三独立 RF3
  Data、一 kernel-FUSE mount；
- raw 4 KiB body、`sync-mode=backend`、`metadata-engine=bbolt`、无 cache/writeback；
- 每格 24 个 SDK 进程、8 个 FUSE POSIX 进程，共用同一 start marker；direct 分配
  7,500 文件，FUSE 分配 2,500 文件；
- 四格共 40,000 条逻辑文件完成记录，低于每个独立矩阵 1,000,000 文件对象/操作
  记录上限；
- old source 工作树 clean，detached HEAD `364770c0`；new source 工作树 clean，
  HEAD `9748bac5`；
- old runner ELF SHA-256
  `448e3426e2ab04aa3f6a9ef44e8fb8abc8e407087e951f0c03c0a88c2f69a720`；
- new runner ELF SHA-256
  `372aa87098f50c20bcffca6df19e2f2860c90b6a4e47e01a25b882aed09433fd`；
- tracked harness SHA-256
  `b0d46723b31d4742e154447b9ff75971bd0d2b66837442ace06350ae72be095e`；
- client、FUSE writer、harness 在四份 report 中一致；
- Go `go1.26.0 linux/amd64`，`CGO_ENABLED=0 GOWORK=off go build -trimpath`；
- kernel `6.12.0-211.73.1.el10_2.x86_64`，2 sockets / 96 logical CPUs，Intel Xeon
  Gold 6336Y @ 2.40GHz；
- four-cell startup load average 分别为 `6.91`、`14.99`、`12.29`、`16.29`；
- 证据根：
  `/srv/compactfs-xfs/disk4/mw-rpc-fastpath-ab-9748bac5.mbgY8k`。

## 4. 原始结果

| 格 | 版本 | wall s | effective s | stage files/s | direct p50/p95/p99 us | FUSE p50/p95/p99 us |
|---|---|---:|---:|---:|---:|---:|
| 1 | old | 76.798407 | 68.037397 | 146.978 | 106034 / 162486 / 221758 | 87988 / 1189571 / 1382134 |
| 2 | new | 74.375576 | 65.632420 | 152.364 | 102249 / 154231 / 204991 | 84975 / 1180424 / 1330657 |
| 3 | new | 74.114398 | 65.644420 | 152.336 | 102702 / 151464 / 212463 | 84886 / 1172605 / 1320806 |
| 4 | old | 75.605201 | 66.856571 | 149.574 | 104377 / 151136 / 205008 | 86641 / 1179234 / 1300463 |

paired median：

| 指标 | old | new | 变化 |
|---|---:|---:|---:|
| wall | 76.201804 s | 74.244987 s | -2.568% |
| effective window | 67.446984 s | 65.638420 s | -2.681% |
| stage throughput | 148.2648 files/s | 152.3500 files/s | +2.755% |
| direct p50 | 105,205.5 us | 102,475.5 us | -2.595% |
| direct p95 | 156,811 us | 152,847.5 us | -2.528% |
| direct p99 | 213,383 us | 208,727 us | -2.182% |
| FUSE p50 | 87,314.5 us | 84,930.5 us | -2.730% |
| FUSE p95 | 1,184,402.5 us | 1,176,514.5 us | -0.666% |
| FUSE p99 | 1,341,298.5 us | 1,325,731.5 us | -1.161% |

这是两格对两格的描述性配对，不是随机化重复实验、置信区间或正式性能资格。

## 5. 完整性与清理

四格全部满足：

- `success=true`、`error=null`，stage `failures=0`；
- `requested=10,000`、`successes=10,000`、`full_readback=true`；
- direct `7,500/7,500` 全部 `combined` + `durable_closed`；
- FUSE `2,500/2,500` 全量读回；
- 三 Data 新增 `20,000` 个 RF3 object path，逐对象 SHA-256 一致；
- 每格 `41` 个 owned process 全部退出，`still_running_owned=[]`；
- 结束后按证据根和 raw work root 复查，无残留进程或 mount；
- 同一 clean source、同一 tracked harness、四格均由 runner 构建产品 ELF。

RF3 是 path-set difference 与正文 SHA 内容关联，不是逐成功写的 API receipt
transcript，也不证明每笔成功写在三副本上均已完成持久提交。

## 6. 证据 SHA-256

| 文件 | SHA-256 |
|---|---|
| report-1-old | `f41c9900f3d4f5cc2f9d0bd168e1f6281444a01eb5d580cedd3ec913121a8059` |
| report-2-new | `26f4ab13b3942b48a4d403b04c9351bed7e8131a1e61949b0ac5d6c0c18ff847` |
| report-3-new | `84dc6d609ad504833056e9a427ce0f68ec319abf274bdbda35e710d9d553f1fc` |
| report-4-old | `22926f13289d5ff367d321e760ab3597d01929bb867debaaaeeea033223a5ced` |
| summary-1-old | `0f1fad8d4a5cb6ef15731b27a42a66bb0857c9a5019b21b78b8e9c19d9cd7a35` |
| summary-2-new | `536cf93ff8f626a05eac68f88935126b6fff5b088b6a18f65402461c30b0a1c8` |
| summary-3-new | `d5a2f02108cf75141743deff76c57f5654c668e12ba41370b2c3a6f38bb2226d` |
| summary-4-old | `a16d117a149fcf8d8d2bec477caedfe9f4d3573b8e52be1142e3fe4349e91048` |
| run-1.log | `d47aeb6f335aacff221638a86bd6ba8144c6d708d008ff390c1e967b6328274c` |
| run-2.log | `aa452e84b06ad142c3d73474e4e5d01df2ed3ea7d4919487d5c03ddc6f6bda97` |
| run-3.log | `40cff2931fae73a229b0e772b13b384c08a013f925929c0680b87d42f69f0c0a` |
| run-4.log | `ec51b2cd27adac59ac37715e7e2a8f82e6eeb8bb96f78d958a618e5823f88fa2` |

## 7. 决策与仍未闭合

- 保留 `9748bac5` 的 canonical-frame 快路径；没有观察到正确性或尾延迟回退。
- 2.5% 左右的 wall/tail 变化不足以单独宣称写路径“已解决”或正式加速；下一步继续
  审计共享 Meta apply、bbolt commit/fdatasync、native WAL 与跨 writer 提交聚合。
- 每臂仅两格、同宿主顺序执行，不能宣称随机化重复、置信区间或正式性能。
- 仍 OPEN：跨 Client/FUSE 扩展、32+ writer 长尾、100k/1M 写路径矩阵、跨物理机、
  物理掉电、torn-write、24h、生产默认切换与正式性能资格。
