# Core durable-generation 去重（2026-11-24）

`67490fe` 在共享 `core.Handle` 上记录 dirty/durable generation 和 backend 等级。成功的
`File.Sync`、`Handle.Fsync` 与 external publish 的 post-publish metadata barrier 只确认
barrier 开始时仍对应的 generation；同一代的 `Close`/`Sync` 复用确认。写入、属性、Discard、
history、SetXattr、Link、Unlink、Rename 和 Remove 只使受影响 inode 的 Handle 失效；失败
barrier 保留重试状态。这个优化没有删掉 `CommitExternal` 的提交前排空、RF3 发布或提交后
`SyncMetadata`，也没有改变卷格式。

回归位于 `fs/core/sync_generation_test.go`，覆盖首次 local/backend Sync、Sync/Fsync 后
Close、写入后再次 Close、失败 Sync 重试、旁路 xattr/rename/remove、以及 external post-
publish barrier 失败后的 Close 重试。`CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet`
和纯 Go build 通过；`CGO_ENABLED=1 GOWORK=off go test -race ./fs/core ./fs/cluster/files`
也通过。

真实诊断使用 disk4 隔离目录，三 Meta weighted Raft、三 RF3 Data、一个 SDK writer、raw
1 MiB chunk、256 B payload、64 B append、n=1000。配对报告
`/srv/compactfs-xfs/disk4/cpfs-gen-formaldiag-67490fe-run2.json`（SHA-256
`6a0ff180570a0a70ee43434beb48b5a16fe0c4b67ccf7efe2cffcdb56687064a`）为 1 轮
legacy/current 诊断，status `pass`，wall 310.541 s；current 的 random_write/append/write
分别为 74.251/63.107/66.834 ops/s，legacy 分别为 1835.570/1911.692/2441.102 ops/s。
与历史 45a2b90 formal 报告的 current n=1000 两轮中位数 69.750/59.187/63.614 ops/s
相比，单轮样本约为 +6.5%/+6.6%/+5.1%。这只是 1×1000 的诊断样本，不能替代声明的
2×(1000,10000) 或 3×(1000,10000,100000) 正式资格，也不能证明跨物理机、掉电或吞吐
扩展性。另两次 current-only 样本（run2/run3）分别为 random_write 63.703/63.352、
append 53.407/54.242、write 57.941/57.515 ops/s，显示同机运行噪声足以影响单次比较。

当前主要瓶颈仍是 weighted Meta 的 Raft/bbolt 持久提交、JSON/RPC 和 RF3 等待；group
commit 或批量 fsync 仍需独立定义确认边界并另行验证。
