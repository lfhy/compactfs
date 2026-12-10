# Whole-file coalescer 顺序调用快路径（2026-12-10）

本步修复 opt-in per-Client whole-file coalescer 在 **只有一个调用在飞** 时仍等待
25 µs 收集窗口的问题。窗口本身很短，但 timer 唤醒在忙主机上会被调度延迟，导致
10,000 × 4 KiB、c=1 的产品路径比关闭 coalescing 慢约 9%。本次只增加客户端调度
快路径；服务端方法、wire、卷格式、capability、Sync/RF3/Lease/Fencing/CAS、
RF3 receipts、session/handle 与 `durable_closed` 边界均未改变。默认仍是关闭。

## 1. 实现

- `wholeFileCoalescer.run` 在连续两个收集窗口都只形成 singleton 后，允许下一个
  已出队调用跳过 timer；`noQueuedPeer` 先做两次 `runtime.Gosched`，让同时启动的
  peer 有机会入队，再检查 queue。
- 新 client 或并发负载仍从完整窗口开始：只有观察到稳定的 singleton 才进入快路径；
  一旦任一窗口形成多调用组，streak 归零。
- 快路径仍执行原 scalar fused create/prepare/upload/publish 流程，并由原有
  per-call handoff 处理未知 ACK、取消与 handle cleanup。
- `fastPaths` 是只读诊断计数器，不参与交付或批次选择。
- 测试覆盖单调用快路径、连续调用自然进入快路径，以及原有并发成组、取消、未知
  final ACK、部分 prepare、重复名、distinct-parent 并发发布、multi-parent 和
  Open policy。

还试验过“两调用也改走并发 scalar、min batch=3”的候选：10k c=2 wall
99.324→103.678 s，p50 14,829→16,051 µs，明显更差，已完整回退；该候选报告保留在
`/srv/compactfs-xfs/disk4/coalesce-lowconc-dirty-20261210.json`，不作为保留实现。

## 2. 验证

提交前：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files \
  -run 'TestWholeFile(Coalescer|Coalescing|Open)' -count=10
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files \
  -run 'TestWholeFile(Coalescer|Coalescing|Open)' -count=1
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

focused 59.494 s、focused race 8.377 s、全仓测试、vet 与 pure build 均 PASS；本地
build SHA-256 `a8a20dfe035689794259d9fe04863822fc85c57626f180d35057f4b4b5895067`。

## 3. 同宿主产品 A/B（dirty diagnostic，非正式资格）

环境：单宿主 loopback，fresh 三 weighted Meta + 三 RF3 Data + Auth + Gateway；
每 cell 10,000 × 4 KiB 新文件，flat parent，一个 SDK 进程内 c 个 goroutine 共享一个
Client，写后逐文件读回。每个独立矩阵 40,000 次操作，低于 1,000,000 上限。两次
runs 均为顺序 fresh cluster，并非交错；只作方向性诊断。

- off run 1：`/srv/compactfs-xfs/disk4/coalesce-pair2-off-20261210.json`
- off run 2：`/srv/compactfs-xfs/disk4/coalesce-pair2-off2-20261210.json`
- old on25：`/srv/compactfs-xfs/disk4/coalesce-pair2-on25-20261210.json`
- fast-path dirty：`/srv/compactfs-xfs/disk4/coalesce-adaptive-dirty-20261210.json`
  SHA-256 `c74028b83fb96e136c4144054c414d53d05f77a2c5eebe2a818f7e202d0ceffb`

| c | off wall 1/2 s | old on25 s | fast-path s | fast/off | fast/old-on |
|---:|---:|---:|---:|---:|---:|
| 1 | 131.390 / 129.466 | 139.033 | 131.123 | -0.5% | +5.7% |
| 2 | 91.671 / 92.867 | 97.270 | 99.324 | +7.6% | -2.1% |
| 4 | 82.353 / 84.909 | 72.679 | 74.986 | -11.5% | -3.2% |
| 8 | 76.390 / 77.439 | 60.320 | 60.166 | -27.8% | +0.3% |

更快为负号（wall 更低）。每个 cell 的 10,000 个文件均为 `durable_closed`，
`rejected=0`、`unknown=0`、`failures=0`、full readback 通过。报告明确
`rf3_verification.status=not_run`；这里只声称产品 Client 工作负载与全量读回，
不声称每个成功写都有 RF3 receipt transcript 或跨机持久性。

结论：顺序 c=1 从旧实现约 139.0 s 回到 off 的 130–131 s；c=4/c=8 仍分别比关闭
快约 11.5% 与 27.8%。c=2 仍比关闭慢约 7.6%，是 batch-of-two 固定成本，当前保留
默认关闭并记为 OPEN；不能把本表当作正式性能、跨机或掉电资格。

## 3.1 Clean commit `af7999c4` 复验

提交后从 clean source 重新 build，同一 ELF SHA-256
`4eeffd7c4a31149073610598e40a752618b2fbc87bc0cb7e71abac5a344a79e1`
分别运行 on25 与 off；两者仍是顺序 fresh cluster，不是交错。

- on25：`/srv/compactfs-xfs/disk4/coalesce-fastpath-clean-on25-af7999c4-20261210.json`
  SHA-256 `3f8b2a7901e091258dbb14b3dc9d3ad2d0a96429c234a7c84e1659bd767310d8`
- off：`/srv/compactfs-xfs/disk4/coalesce-fastpath-clean-off-af7999c4-20261210.json`
  SHA-256 `09a9fd33ac5985d5bf61791f8bfdefc7b265306bf35296554fa253fc53bc1006`

| c | off wall s | on25 wall s | on/off | off p50 µs | on p50 µs | off p99 µs | on p99 µs |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 129.216 | 130.323 | +0.86% | 9,039 | 9,039 | 12,408 | 12,165 |
| 2 | 91.159 | 99.667 | +9.33% | 13,167 | 15,125 | 20,356 | 19,566 |
| 4 | 82.145 | 74.084 | -9.81% | 24,327 | 21,179 | 40,710 | 39,129 |
| 8 | 78.592 | 58.870 | -25.09% | 48,652 | 31,470 | 93,519 | 54,790 |

每 cell 仍是 10,000/10,000 `durable_closed`、0 failures、full readback；off 的 c2/c4
分别有 5/1 个 `create_lease_fallback`，on 全部为 combined，都不是被当作成功的
unknown/indeterminate。报告仍是 `rf3_verification=not_run`。

clean 结果与 dirty 方向一致：c1 已回到 off 的约 0.9% 范围；c4 约 9.8%、
c8 约 25.1% 快于 off；c2 仍慢约 9.3%。因此默认继续关闭，c2 的 batch-of-two
固定成本仍是 OPEN。

## 4. 未闭合

- 同一 ELF 只做了顺序 on→off，不是交错多轮；不能量化宿主漂移；
- c=2 低频形态仍负收益；需要不同批次策略或服务端两调用路径的证据；
- 跨 Client/进程聚合、32+ writer 尾延迟、真实 FUSE/Afero/NBD 形态；
- 跨物理机、物理掉电、24h、正式性能资格。
