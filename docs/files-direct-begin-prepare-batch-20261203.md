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
