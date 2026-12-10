# 写路径 FUSE 长尾与 direct writer 并发轮换（2026-12-11）

状态：scoped 诊断证据；性能优化、跨机、掉电与正式性能资格仍 OPEN。

## 目的

上一轮 mixed direct+FUSE c32 单格（`104d906d`）出现 FUSE p99 2.25s，
但起始 load 为 11.76，且有历史 standalone 数据不足的问题。本轮在同一
clean HEAD、同一 runner-built ELF、同一 disk4 磁盘上做以下轮换：

1. standalone direct c32，10,000 × 4 KiB；
2. standalone kernel-FUSE c8，10,000 × 4 KiB；
3. mixed direct24 + FUSE8，10,000 × 4 KiB；
4. mixed direct8 + FUSE8，10,000 × 4 KiB；
5. mixed direct1 + FUSE8，10,000 × 4 KiB。

所有格均为真实产品进程、真实 kernel-FUSE mount、全量读回、0 失败。
这是同宿主 loopback 诊断，不是正式性能、跨机、掉电或 24h 资格。

## 二进制与环境

- 源码：clean `a3d1c6c3`，runner 从该 commit 直接构建。
- 产品 ELF SHA-256：
  `9ec0bdfaa97782ca4cb8a241f0defe466d8da6bfb591f65c48c6f11fd802b3f1`。
  五个 benchmark 报告的 `environment.binary_sha256` 全部相同。
- 构建：`CGO_ENABLED=0 GOWORK=off go build -trimpath`。
- 架构：单宿主，loopback TCP，1 Gateway + Auth + 3 weighted Meta +
  3 RF3 Data；mixed 另有 1 个真实 kernel-FUSE mount 进程。
- 输出全部位于 `/srv/compactfs-xfs/disk4`，未触碰 `/data1`。
- 负载不是空载：各报告起始 load 为 9.2–14.6（96 vCPU）。
  所有格均在 benchmark 自身真实进程负载下运行，只能做同宿主描述性比较。

## 结果

| 格 | direct writers | FUSE writers | wall (s) | 测量窗 (s) | 总 p99 (ms) | direct p99 (ms) | FUSE p99 (ms) | FUSE p95 (ms) | FUSE p50 (ms) | 失败 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| standalone direct c32 | 32 | 0 | 72.997 | — | 474.366 | 474.366 | — | — | — | 0 |
| standalone FUSE c8 | 0 | 8 | 142.181 | 107.056 | 102.023 | — | 102.023 | 94.906 | 85.235 | 0 |
| mixed d24 f8 | 24 | 8 | 89.917 | 80.984 | 1,946.579 | 335.188 | 2,275.790 | 1,828.413 | 86.733 | 0 |
| mixed d8 f8 | 8 | 8 | 108.042 | 90.255 | 738.621 | 98.964 | 770.571 | 671.058 | 86.666 | 0 |
| mixed d1 f8 | 1 | 8 | 139.515 | 107.903 | 172.936 | 19.849 | 174.826 | 158.826 | 88.883 | 0 |

补充：

- mixed d24：direct 7,500/7,500、FUSE 2,500/2,500，全部读回；
  direct 全部 `durable_closed`，shared start 与 lane overlap 均为 true。
- mixed d8：direct 5,000/5,000、FUSE 5,000/5,000，全部读回。
- mixed d1：direct 1,111/1,111、FUSE 8,889/8,889，全部读回。
- standalone FUSE：10,000/10,000 verified，`fuse_readback` 全量；
  `close_eintr=46`，均在显式 fsync 后的 `close(2)` 上，读回逐字节一致。
- standalone direct：10,000/10,000 readback，RF3 spot check 通过。
- 所有报告 `success=true`、`cleanup_errors=null`，无残留 mount/端口/进程。

## 观察

1. **FUSE p50 几乎不随 direct 并发变化**：85.2 / 86.7 / 86.7 / 88.9ms。
   这说明不存在“整体吞吐变慢”或稳定的每请求额外延迟。
2. **FUSE 长尾随 direct writer 数近似线性增长**：

   - 0 direct：p99 102ms；
   - 1 direct：p99 175ms；
   - 8 direct：p99 771ms；
   - 24 direct：p99 2,276ms。

   每增加一个并发 direct writer，FUSE p99 约增加 80–95ms。
3. **direct 侧本身没有异常尾巴**：d24 p99 335ms，低于 standalone c32
   的 474ms；mixed 中 direct p50 甚至更低。长尾集中在 FUSE 侧。
4. 现象更像“direct 最终发布占用某个共享串行区，FUSE 请求在错误窗口
   排队”，而不是 Data 吞吐耗尽：p50 不变、0 失败、主机 96 vCPU 未饱和。

## 归因边界（未确认）

同轮 mixed profile（`--profile mixed --targets all --cpu-trigger
first-mixed-write --pprof-runtime`）复现了 FUSE p99 2.383s，但 30 秒
Meta-1 block profile 中 15.97s/18.19s 是空闲 `selectgo`，mutex profile
仅 27.21ms，未把长尾归因到已采样的 `Server.mu` 竞争。这并不证明
`Server.mu` 无关，因为：

- profile 只覆盖 Meta/Data，不覆盖 FUSE mount 进程；
- 30 秒采样窗不覆盖完整 82 秒测量窗；
- mount 进程内部的 FUSE 队列、go-fuse 回调并发、连接复用或 core 锁
  尚未被采样。

因此本记录不宣称任何根因或优化收益。

## 证据路径

| 格 | 工作目录 | report SHA-256 |
|---|---|---|
| direct c32 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-0byhq76m` | `df0f8bc4d8da53cbeb031e322c4a101e9f7191dbde50cf717b37ed29748a56e9` |
| FUSE c8 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-k8bafpwi` | `ee56c7842877a39084d7df6f8a947d1626082a7d7035b6ee89e9d58cc13f5819` |
| mixed d24 f8 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-wnh_qjv4` | `eaab827210c8b4236008dfe3b2489f7ab87774c868fb9130c0891f13c9e4df4b` |
| mixed d8 f8 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-xwlzqhti` | `1da1adeaf73aed365895ef36c9b4ee271b37429ac364e9351d24da6e2dbaf5b6` |
| mixed d1 f8 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-3_q7rxmk` | `3afef6aa4f88efda1dcab638c4cc610e561f0bbb81f69a7fcfd40a05865b9cd0` |
| mixed profile | `/srv/compactfs-xfs/disk4/compactfs-pprof-cpim4yll` | `d2c7b0cb7d27667a1b23eaa044f2c9ff8078b8d89923c3f72887fa0bd8bd22ad` |

profile manifest SHA-256：
`efee8b05db57fcfad29b19a27ad178f884c27762b4bd34fe2bcfe15d1d22c2f0`；
profile summary SHA-256：
`4b4be8ba53ea348f83c627f1c680edd141e5d9f05186db92c9daac519d682d0d`。

## 下一步

1. 给 FUSE mount 进程增加仅回环的诊断入口（pprof/goroutine/block/mutex），
   或在 benchmark 中采集 mount 的 off-CPU/队列证据；没有 mount 证据前
   不改产品锁。
2. 若确认 mount 在等待 Meta/Data 的共享串行区，再做**单一**锁范围改动：
   最终发布前在短锁内 pin session/handle/lease/file，释放全局状态锁后
   完成 Authority/RF3/fresh Sync，再短锁收尾；必须保持 close/abort/
   quiesce/retire/evict 竞态、crash-prefix、RF3/Sync/Lease/Fencing/CAS
   与 `durable_closed` 不变。
3. 任何候选必须做同 ELF 交错 A/B（至少 off/on/on/off）与真实子进程
   SIGKILL 前缀；负收益回退。
4. 本记录不改变生产默认；publish-close coalescing 仍为 0/关闭。

