# Whole-file coalescer：两调用回归 scalar 路径（2026-12-10）

上一版 opt-in per-Client coalescer 已经消除了 c=1 的 25 µs timer 回归，但同一 ELF 的
产品 10,000 × 4 KiB 结果中 c=2 仍比关闭 coalescing 慢约 9%。本步只修改客户端调度：
稳定两调用负载观察到两个 pair 窗口后，第二个并发调用直接走既有 scalar fused
create/prepare/upload/publish lane；第三个及以上并发调用仍进入原 K≤8 batch。
服务端方法、wire、卷格式、capability、Sync/RF3/Lease/Fencing/CAS、RF3 receipts、
session/handle 与 `durable_closed` 边界均未改变。默认仍关闭。

## 1. 实现

- `wholeFileCoalescer` 增加 `pairStreak`、`inFlight` 与只读诊断计数
  `pairBypasses`。
- 每次 `CreateDataWriteClose` 在 coalescer 已启用时先 `reserveCall` 占用一个
  in-flight 名额，并立即 `defer release`，覆盖 coalesced 与 scalar 两条返回路径；
  panic 或提前返回不会泄漏名额。
- 当 in-flight 恰好为 2 且已有连续两个成功 pair batch 时，第二个调用绕过收集窗口，
  走原 scalar lane。第一个调用仍由收集器按 singleton 路径执行。第三个调用出现时
  立即清零 pair evidence 并保留 batching；更宽的组不会沿用两调用回退。
- pair evidence 只在 pair batch 实际返回、且不是 definite pre-mutation refusal 时
  累加；同一请求名的 EEXIST 回退不会留下虚假的两调用证据。
- 新 client、c=1、取消、unknown ACK、partial prepare、重复名与 multi-parent 语义
  均沿用原路径。

## 2. 验证

提交前执行：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run 'TestWholeFile(Coalescer|Coalescing|Open)' -count=5
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run 'TestWholeFile(Coalescer|Coalescing|Open)' -count=1
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

新增测试覆盖稳定两 writer 在完成真实 durable write/readback 后确实发生 bypass、
`inFlight` 最终归零、恰好两个调用才触发 bypass、第三个调用清零证据，一个 pair
batch 只推进一次 evidence，以及 pair batch 的 definite refusal 不留下 pair evidence。
focused `-count=5` 37.400s、focused race 10.531s、全仓 test/vet/pure build PASS。

## 3. 同宿主产品 A/B

环境为单宿主 AlmaLinux 10.2 / kernel 6.12.0-211.73.1.el10_2 / Go 1.26，
CGO off、GOWORK off，disk4 隔离根
`/srv/compactfs-xfs/disk4/writepair-ab-20261210-LqyK0N`。每次 invocation 创建 fresh
三 weighted Meta voter、三 RF3 Data、Gateway 和 Auth；一个产品 SDK 进程内 1/2/4/8
个 goroutine 共享一个 Client，同一父目录写 10,000 个唯一 4 KiB 文件并逐文件读回。
每个独立矩阵 40,000 次操作，低于 1,000,000 的 file/record 上限。

同一 dirty 源码与同一 ELF SHA-256
`529b117be3637a4c926cefc39fb4dfbd45cf0b83296b9a552308b78128c4c9de`
分别跑 off（window=0）和候选（window=25 µs、max=8）。HEAD 为 `ca769605`，
源码含本步未提交候选，因此这是方向性诊断，不是 clean qualification。该 ELF 是
最终实现：一个 pair batch 只增加一次 evidence，连续两个成功的 pair 窗口后才允许
exact-two bypass。

- off：`off-final2-10k-report.json`
  SHA-256 `7f82a6aaa4de194285708ab98f8261024a40c7f7e2011ee7413726c68d917fd6`
- on：`on-final2-10k-report.json`
  SHA-256 `4b94ec600e05fc6c4bf9bb1bb5dbf2b734507dd8c4114aa62dd7f8358bfa6056`

| client threads | off files/s | on files/s | on/off wall | off p50 µs | on p50 µs | off p99 µs | on p99 µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 77.242 | 74.658 | +3.46% | 9,039 | 9,404 | 12,408 | 12,909 |
| 2 | 108.327 | 107.398 | +0.86% | 13,167 | 13,431 | 20,356 | 20,763 |
| 4 | 117.714 | 138.159 | −14.80% | 25,816 | 21,179 | 42,354 | 37,609 |
| 8 | 125.787 | 170.771 | −26.34% | 49,625 | 31,470 | 93,519 | 53,715 |

四个 off cell 与四个 on cell 的 10,000 个文件全部为 `durable_closed`，
`rejected=0`、`unknown=0`、`failures=0`、full readback 通过。off 的 c2/c4 分别有
15/1 个 `create_lease_fallback`，on 的 c2 有 20 个，其余 cell 全部 `combined`；
这是既有回退语义，不是 unknown 或失败。报告明确 `rf3_verification.status=not_run`，
不声称每个成功写都有 RF3 receipt transcript。

结论：c=2 从上一版 clean 结果的 +9.33% 回到本次 +0.86%，并保留了 c=4 约 14.8%、
c=8 约 26.3% 的 wall 收益。c=1 的 +3.46% 与上一版 +0.86% 同属单次 fresh-cluster
噪声范围，不能据此宣称 c=1 改善或退化被精确量化。

## 4. 未闭合

- off/on 是顺序 fresh cluster，不是交错多轮；宿主漂移与 leader 变化未分离。
- 只覆盖 10k × 4 KiB、同一 Client/同一父目录；32+ writer 尾延迟、跨 Client/进程、
  FUSE/Afero/NBD 形态仍 OPEN。
- 稳定 c=2 依赖两个调用持续重叠；稀发或非同步到达的两调用仍会先形成一个 pair
  batch。需要更长稳态与到达时间分布实验，不能把本表外推为所有 c=2 工作负载。
- 跨物理机、物理掉电、24h 与正式性能资格仍 OPEN。
