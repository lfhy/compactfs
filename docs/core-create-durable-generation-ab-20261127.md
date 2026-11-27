# Create durable generation A/B（2026-11-27）

本记录绑定 `243277f` 的 `fs/core` 小写创建路径优化。严格复制的 `CreateFile` 已经由成功的 replicated `Update` 和 native `Sync` 确认后，直接把当前 handle generation 标记为 backend durable；后续第一次 `ExternalSnapshot`/`Sync` 不再重复一次元数据同步。未知 capability、local、eventual 和已经发生写入的 generation 仍走原来的 dirty 路径。这个改动没有跳过 Authority quorum、Apply、Data RF3、native Sync 或确认边界。

## 实验绑定

- 运行目录：`/srv/compactfs-xfs/disk4`；没有使用 `/data1`。
- 基线源码：`fb7a43e`，干净 worktree；二进制 SHA-256 `62eb75eadd7d66b7e4b6973126a920d3f59d7f4a5d52cf3df6e92219bc1a1484`。
- 候选源码：`243277f9928de4ee31732b749117055d101163f9`，干净 worktree；二进制 SHA-256 `54ab7d6bc3966111de2575a50a75a182853038012ed87ab64bbed77b893b8ebe`。
- harness SHA-256：`2130215d34a1a9be85f36530f5881ba2034190284313e36c7e230e32ea6c1221`。
- 构建与运行：Go 1.26.0、Linux amd64、`CGO_ENABLED=0 GOWORK=off`；现有 `GOPATH`、`GOMODCACHE`、`GOCACHE` 显式复用，避免隔离 HOME 触发无关模块下载。
- 拓扑：1 Gateway、1 Auth、3 weighted Meta、3 RF3 Data、独立 writer；三 Meta 实际 weight `1/1/1`、priority `100/80/60`。这是同一宿主机 loopback 多进程 smoke，不是跨物理机或掉电证明。
- 成功原始报告：
  - 基线 `/srv/compactfs-xfs/disk4/cpfs-create-durable-before-report-v2.json`，SHA-256 `c174123702aeafd4ee0a2ecab7705f6f4ebf4341bd429c0fbc68f38cc0200c1c`；summary SHA-256 `27d494bfe7088b06ac746f05b6ee3477f40a18db11dc70a9a11b31e8ccd59a6b`。
  - 候选 `/srv/compactfs-xfs/disk4/cpfs-create-durable-after-report-v2.json`，SHA-256 `943a7b52c029ea25dd312fa40eb64bf59d34beeefba2feb26ec3c1a00a7d5881`；summary SHA-256 `599e8084593e8b3d9fec5c232f611dee8929b72b8b3fad680ca19362370bd660`。

## 成功配对的观察值

每个 stage 都是同一个 smoke harness 的一次成功运行；ops/s、墙钟和百分位来自报告的 measured window。百分比是候选相对基线的单次观察值。

| stage | 基线 ops/s | 候选 ops/s | ops/s 变化 | 基线 wall | 候选 wall | p50 基线→候选 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `seed-smoke-data` | 118.932 | 121.970 | +2.55% | 8.416096s | 8.226810s | 223516→214836µs |
| `smoke-randomwrite-c2` | 135.675 | 136.628 | +0.70% | 7.424439s | 7.323655s | 14538→14538µs |
| `smoke-write-c1` | 97.306 | 102.011 | +4.84% | 10.327616s | 9.827358s | 9979→9592µs |
| `smoke-write-c2` | 115.911 | 120.194 | +3.70% | 8.676144s | 8.325894s | 17033→16372µs |
| `smoke-append-c1` | 103.448 | 103.522 | +0.07% | 9.676488s | 9.677114s | 9404→9404µs |
| `smoke-append-c2` | 103.183 | 104.006 | +0.80% | 9.708333s | 9.627134s | 19182→19182µs |

两次成功报告均为 `success=true`，这些 stage 的 failures/errors 均为零，RF3、CAS、snapshot 和 cleanup 检查通过。该表只有一对成功基线/候选运行，受共享宿主调度、leader 状态和缓存影响，只能说明当前版本的方向性观察，不能作为正式性能资格或稳定百分比结论。正式旧/新对比和百万级资格仍按验收矩阵单独绑定。

## 保留的失败运行

候选第一次运行 `/srv/compactfs-xfs/disk4/cpfs-create-durable-after-report.json` 在 `seed-smoke-data` 的 938/1000 处因两个 Data HTTP 503（capacity exhausted）停止；该报告及其 summary、artifact 和原始 work directory 均保留。随后重建隔离目录重跑才得到上面的成功报告。这个失败属于该次运行的 Data 容量/资源状态，不能删除、改写或计入 PASS。

## 验证与边界

源码提交 `243277f` 已完成受影响包 normal/race、全仓 `go test`、`go vet` 和纯 Go `go build -trimpath`；A/B 只覆盖同宿主 loopback。回滚点是父提交 `fb7a43e`。当前主要小写成本仍在 Authority/Raft durable command 串行和每次 Sync/quorum/RF3 确认，真正的生产 group commit 尚未闭合；HashiCorp 默认切换、离线 migration executor/rollback、跨物理机网络、物理掉电、在线 RAID/EC 故障写入仍开放。
