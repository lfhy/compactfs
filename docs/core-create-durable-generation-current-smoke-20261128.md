# Current smoke after external pre-drain fix（2026-11-28）

这是 `fc29951`（`74560ed` 的 HashiCorp 状态读优化加上 external pre-drain 修复）在 disk4 的一次完整 `smoke` 运行，用来确认修复没有破坏前一处 Create generation 优化。运行使用 `CGO_ENABLED=0 GOWORK=off`、三 weighted Meta、三 RF3 Data、单 Auth、loopback 多进程和独立 writer；没有使用 `/data1`。

- 二进制：`/srv/compactfs-xfs/disk4/cpfs-create-durable-fc29951/compactfs`，SHA-256 `c195eddadc9444cbdd09f0ff6805b2b881e21c4d9a2d9098eda79e73e136c306`。
- report：`/srv/compactfs-xfs/disk4/cpfs-create-durable-fc29951/report.json`，SHA-256 `aeb492b96709b4089e0dbf56b233e552fbe43791d76d13e0987493cb618fc284`。
- summary：`/srv/compactfs-xfs/disk4/cpfs-create-durable-fc29951/summary.json`，SHA-256 `44caec39fa80dd5596abf0ecf1218a836c3b4647e514247fbd72bc1c27adc3db`。
- summary artifact manifest 的 report/summary SHA 与上面一致；raw work directory 保留在 `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-qv7grftk`。

关键 measured stage：`seed-smoke-data` 114.209 ops/s（8.762309s），`smoke-randomwrite-c2` 130.005 ops/s（7.724650s），`smoke-write-c1` 99.430 ops/s（10.077693s），`smoke-write-c2` 121.689 ops/s（8.225782s），`smoke-append-c1` 102.590 ops/s（9.776807s），`smoke-append-c2` 102.605 ops/s（9.777250s）。所有 stage failures/errors 为零，报告 `success=true`，RF3/CAS/snapshot/cleanup 检查通过。

这是一轮同宿主 loopback smoke，不能独立证明稳定吞吐提升、跨物理机或掉电能力；与 `fb7a43e` 基线及 `243277f` 单对 A/B 的差异受 leader、缓存和共享宿主调度影响。当前主要成本仍是 Authority/Raft durable command 的 bbolt commit/fsync、RPC JSON 和串行确认，正式 group commit、旧/新资格和百万级复验仍开放。
