# Files `direct.begin_prepare_batch`（2026-12-03）

提交 `2e185eeb` 为固定 chunk、raw、无 history 的 whole-file K=1..8 首窗口增加可选控制面批量请求。`VolumeInfo.BeginPrepareBatch` 是连接内不可变 capability，重连时 capability 改变会 fail closed；方法使用严格 JSON schema，拒绝未知字段、重复键、尾随值和错误 item 数量。

服务端先在不产生副作用的 `s.mu` 校验 session、principal、Handle、重复项、大小、descriptor、raw reference、chunk hash 和 bounded plan capacity，然后逐 item 调用既有 begin/prepare admission。每个 item 仍保留自己的 Gate、writer lease、Lease/Fencing/CAS、placement reservation、RF3 Data grants、native Apply/Sync 和最终 Close 边界；批量只合并一次控制 RPC，不合并 Authority ranges 或 native durability。若全部 item 明确 fallback，客户端回到原 scalar `direct.begin_prepare`；busy、拒绝、malformed、transport error 或失去 ACK 都不重放。部分已准备计划在客户端已知时逐个 abort，服务端在后续 item 出错、busy、fallback 或 malformed 时 drop 之前的计划。

新增回归覆盖严格 wire、旧 peer、重连 capability 不可变、unknown ACK 不重放、全量 fallback、部分 prepared 计划清理和空 leased fallback。主树验证：

- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run 'TestDirectBeginPrepareBatch|TestCreateDataWriteCloseBatch' -count=1` PASS，18.214s；
- `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/files -run 'TestDirectBeginPrepareBatch|TestCreateDataWriteCloseBatch' -count=1` PASS，23.540s；
- `CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -count=1` PASS（serial private gate 99.523s；主树全仓日志中的 Files 包 101.920s）；
- `TMPDIR=/srv/compactfs-xfs/disk2/t CGO_ENABLED=0 GOWORK=off go test ./... -count=1` PASS，103.55s，日志 SHA-256 `6135be2726b8afc8810773b7cce89aeae81718328b69250c6cd1f90d6682e5dc`；Authority 固定端口包另行 serial PASS，日志 SHA-256 `eda17653f3517a19587ef1ad57e2457694206e6307f99ff831a39a37b10a5e80`；
- `CGO_ENABLED=0 GOWORK=off go vet ./...` PASS；纯 Go build ELF SHA-256 `0c1058c1000848158f76bf3850b3cdfcb2c7273648f4f7a8481e384b5be895cf`。

该步没有做 A/B，因此没有吞吐或旧/新性能结论。证据仍限同宿主三 voter/三 Data 机制测试；跨物理机、掉电、正式 old/current qualification、HashiCorp production cutover 和在线 rollback 仍 OPEN。卷格式、导出协议和确认即持久边界没有变。

## 2026-12-03 busy 回归修复（提交 `48f6cbe2`）

首次真实三 Meta/三 RF3 Data batchcmp 诊断在 cleanup permit 异步回收尚未完成时复现了失败：前 7 个 K=8 请求完成后，`MaxPlans=64` 个 cleanup permit 暂时占满，服务端对第 8 批全部返回显式 `busy`（`leases=0`，没有 Direct/Object）。客户端误把这组无副作用的 pre-Acquire busy 当作“item 0 did not prepare”，因此原报告必须标为 FAILED/INCOMPLETE，不能作性能结果。失败报告保留在 `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-axek_g8g`（report SHA-256 `b9e02fc3e33c640564ec9d82de3bb5ad0ccd6d54a6352e6cdf86e35d712f476`，summary SHA-256 `40fa7e0c511089f84dc5228a2c524d66c23ba1d4c21b84b9a4171f4e03e7797f`）。

`48f6cbe2` 仅在整批每项均为 `busy`、`errno=0` 且没有 Direct/Object 时按 scalar `beginPrepare` 的 2 分钟上限、2ms 间隔重试。transport error、malformed、partial prepared、mixed busy/fallback 和已分配计划继续禁止重放；全 fallback 仍走 scalar。新增回归确认 busy→成功不调用 scalar begin。隔离真实集群 `batchcmp-files=8` 在修复后通过：warm scalar 64、warm batch 64、scalar 8、K=8 batch 8，完整读回与 RF3 correlation 通过；report `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-2bz0f8bu/report.json` SHA-256 `3aef100e0f2455fe503f5fdf6e623d8b3d1a644bdfa21435e7fe73d5273676f7`，summary SHA-256 `5e778894ed7fefc42854ed5321596a4d314f462055d2c9111220437a775ebed2`。这只是回归修复证据，不是吞吐、旧/新资格或跨机证据。

修复后门禁：focused normal 2.472s、focused race 3.708s；`go test ./... -count=1` PASS，日志 SHA-256 `be38602ad933fd7d0a8823887c695f83b29cb7e7dc1eaa8e56a3d7746ad7efa7`；`go vet ./...` 日志 SHA-256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`；纯 Go build ELF SHA-256 `cae19856dad36e5ffcb96b78e0dc760c96e7177ab6d421dfc692aeedfab2dee8`。卷格式、Authority range、RF3、native Sync、确认边界和重放规则没有变化。

## 当前 HEAD 三轮 aggregate batchcmp（2026-12-03）

修复后按 `scalar-first`, `batch-first`, `scalar-first` 顺序完成三轮独立三 Meta/三 RF3 Data 同宿主 loopback 诊断；每轮 warm scalar 64、warm K=8 64，测量 scalar 1000 文件与 K=8 125 请求/1000 文件，64 KiB raw、c=1、完整逐文件读回。三轮均 `success=true`、声明顺序匹配、0 failures、1000/1000 `durable_closed`，batch 每轮 capability=true、125/125 requests 和 1000/1000 files 成功、0 readback failures；每轮 RF3 检查均报告 4000 个新 backend object paths 与三 Data SHA 一致。

按计时窗口（不含最终读回）scalar/batch files/s 分别为 `152.664/263.788`、`150.849/271.090`、`159.209/266.282`，配对 ratio 为 `1.727895x/1.797095x/1.672528x`，中位数 `1.727895x`。包含 setup 的 worker exec ratio 为 `1.410456x/1.438837x/1.366363x`，中位数 `1.410456x`。这是整条 whole-file batch（create batch、K 路并行准备/RF3、final publish/close）的 aggregate diagnostic；现有 harness 没有单独统计 `direct.begin_prepare_batch` RPC，不能把 ratio 归因给该单个控制请求，也不是正式 old/current、跨物理机、掉电或 1M qualification。三轮 artifacts：

- `/srv/compactfs-xfs/disk4/cpfs-multiwriter-benchmark-4ns3arg3/report.json` SHA-256 `923870b9d3ac89477ddebe65f788db43333c5bbf0f75393b2a117ec38bd47e1f`，summary `635400c90d1fa65c5bcbf9bb50dfffef2f93d85f54a0ca7a0970c4204d32a9a3`；
- `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-69bz_ha8/report.json` SHA-256 `db1d0fe0f03ee6f005686a7946035729d754008711916c17df135b160ce5552d`，summary `f637f102a0ee44e710e81b538682ad795c92bcaf5f3e4e2291ea93f8eb711411`；
- `/srv/compactfs-xfs/disk2/cpfs-multiwriter-benchmark-j5brdb_r/report.json` SHA-256 `15f48a0ecdd1301e251df8b201af770773b82b99241185fa694929a2bda3ac5f`，summary `c6c29fc103f485191e965bbfe353cc62dde9cbf49b46b952d37b74e3e214f7b7`。

当前 ELF 的 module build info 绑定 `ea0f5ee5`；本轮只证明修复后 aggregate path 可持续完成。若要单独评估 `direct.begin_prepare_batch`，仍需同一 whole-file batch 代码下关闭该 capability 的 paired A/B 或方法级实际计数。
