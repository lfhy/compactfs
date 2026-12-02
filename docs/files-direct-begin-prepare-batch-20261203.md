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
