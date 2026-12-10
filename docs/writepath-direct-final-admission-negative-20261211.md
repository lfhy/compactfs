# direct-final admission bound 负结果（2026-12-11）

状态：候选已实跑并回退；不是性能收益。

## 假设

五格轮换证明 FUSE p99 随直接 writer 并发近似线性增长，而 p50 不变。
最开始的安全假设是：多个 direct final 请求全部排在 `Server.mu` 上，
FUSE/元数据请求被这些等待者队头阻塞。若能限制 direct final 等待者
数量，FUSE 长尾应显著下降。

为此实现过 default-off `DirectFinalConcurrency`：scalar
`direct.publish_commit_close` 与 coalesced/explicit batch 在进入既有
`Server.mu` 发布区前最多允许 N 个 direct final 排队。它不改变身份、
Lease/Fence/CAS、RF3 receipts、Sync、close、恢复或卷格式。

## 实验

- clean `950947af`，四个 benchmark 报告的产品 ELF SHA-256 均为
  `906bddc0161a8b626bebb9026fa3f971b638feb979eefd345c8aa5330bada85f`。
- 每个格：mixed direct24 + FUSE8，10,000 × 4 KiB，真实产品进程，
  真实 kernel-FUSE mount，shared start，完整两 lane 读回。
- 顺序：slots=0、1、1、0。
- 所有四格 `success=true`、0 失败、`mixed_lane_overlap=true`、
  direct 7,500/7,500 + FUSE 2,500/2,500 全量读回、clean teardown。

| 顺序 | slots | wall (s) | 测量窗 (s) | FUSE p50 (ms) | FUSE p95 (ms) | FUSE p99 (ms) | FUSE max (ms) | direct p99 (ms) | 失败 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 90.854 | 82.209 | 87.348 | 1,893.336 | 2,288.034 | 2,733.094 | 357.754 | 0 |
| 2 | 1 | 89.644 | 80.906 | 85.947 | 1,894.800 | 2,344.914 | 2,751.499 | 349.645 | 0 |
| 3 | 1 | 90.634 | 81.778 | 87.455 | 1,856.254 | 2,190.001 | 2,721.742 | 341.794 | 0 |
| 4 | 0 | 90.459 | 81.616 | 86.355 | 1,917.567 | 2,332.188 | 2,648.634 | 347.160 | 0 |

## 结论

- slots=0 的 FUSE p99 为 2,288/2,332ms；slots=1 为 2,345/2,190ms。
  两组在同一 80–82s 测量窗内重叠，没有可辨识改善。
- direct wall、p99 和 FUSE p50/p95 同样没有方向性变化。
- 因此“限制 `Server.mu` 前的 direct final 等待者数量”不是有效修复；
  FUSE 长尾不是简单由 direct final 的 mutex 排队深度造成。
- 候选配置与 benchmark 开关已由 commit `6f44cfa5` 回退，不保留
  dead config。此次负结果不改变生产默认、卷格式或任何持久边界。

## 证据

| 顺序 | slots | 工作目录 | report SHA-256 |
|---:|---:|---|---|
| 1 | 0 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-aivvqws1` | `71696226eff946873fe6420cc7be3b8333c45a2f959232ba59be660bd469d259` |
| 2 | 1 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-1a2au_in` | `94ebfada05ddb1f62d41710351b769ae589f3dee22c521a3a79e0ae3ec574d4b` |
| 3 | 1 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-fxnsjwnw` | `2d2605c40d654a48fe79c5936e27e92ddb5857e4b5eec1775c5ef0f33c49bed5` |
| 4 | 0 | `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-g8l19qhs` | `2badb8b2e8b66f5912510909b8b4428c624ed046456300459af12fd5a69a5794` |

## 下一步

不再重复 direct-final 排队深度实验。FUSE 长尾必须在 mount 进程内部
取证：真实 mixed 运行期间采集 mount 的 goroutine/block/mutex/off-CPU
或等价队列证据，再判断是 go-fuse 回调、远端连接复用、core 锁还是
其他服务端串行区。任何后续产品改动仍需真实读回、SIGKILL crash-prefix
与同 ELF 交错 A/B；跨机、物理掉电、24h 和正式性能仍 OPEN。

