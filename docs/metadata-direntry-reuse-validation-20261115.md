# FUSE 目录项临时对象复用验证

本次变更只调整 `export/fuse` 的目录句柄：`Readdirent` 把 `gofuse.DirEntry` 写入句柄内的复用槽，调用方在下一次 `Readdirent` 前立即消费该指针。`raw.readDirectory` 已在添加到 wire reply 和重放记录时复制结构，因此不会跨调用保存指针；目录页、dots、seek、部分消费和 READDIR/READDIRPLUS 切换的语义不变。

编译器和局部基准显示，每项临时目录项从约 43.1 ns、48 B、1 次分配降至约 19.5 ns、0 B、0 次分配。真实同卷 100,000 项测试（`/data1/cpfs-known-parent-bench-20261115/baseline-volume`，raw、4 MiB、local worker、`kernel-metadata-cache=false`、单并发、逐次 fresh mount，全部 `errors=0`）未形成可归因的吞吐提升：8 组交错的 `readdir` 中位数约 275,784→278,920 项/s，`readdir-stat` 约 320,447→323,218 项/s；重复遍历的 4 组中位数约为 400,925→404,526 和 329,436→329,718 项/s。分配减少作为 GC 压力收益保留，不能据此宣称达到 XFS；逐项 bridge identity、lookup 引用和 FORGET 仍是主要成本。

验证包括 `CGO_ENABLED=0 GOWORK=off go test ./export/fuse`、`CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse`、真实挂载目录分页/部分消费回归及完整字段校验。生产挂载未触碰。
