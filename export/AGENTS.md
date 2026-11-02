# export：文件与块导出协议

继承[根开发约定](../AGENTS.md)。本目录只作分组，公开实现位于 `fuse/` 和 `blk/`。

## 架构与开发思路

- 两个协议都使用 `fs/core`，不各自维护一套文件内容、缓存或上传调度。
- FUSE 的 inode/reply/splice 留在 `fuse/`；NBD 的协议、卷适配和 Linux 挂接合并在 `blk/`。
- 协议差异在适配器转换，不把 go-fuse 类型带回 core，也不让 blk 依赖 FUSE。
- Flush、Fsync、FLUSH 与 FUA 必须按明确的持久化边界映射，不能只为了基准成绩提前应答。
- 新导出协议直接复用共享引擎，确有不同语义时先说明边界，再扩展必要接口。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/... ./fs/core ./cmd`；协议或持久化变化配套实际读回和重开验证，并更新 `codemap/` 流程。
