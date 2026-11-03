# export：协议与应用接口

继承[根开发约定](../AGENTS.md)。本目录只作分组，公开实现位于 `fuse/`、`blk/` 和 `afero/`。

## 架构与开发思路

- 三种入口都使用 `fs/core`，不各自维护一套文件内容、缓存或上传调度。
- afero 提供应用内 Fs/File 适配，管理路径、句柄偏移与打开标志；调用方保留 core 及依赖资源的所有权。
- FUSE 的 inode/reply/splice 留在 `fuse/`；NBD 的协议、卷适配和 Linux 挂接合并在 `blk/`。
- 协议差异在适配器转换，不把 go-fuse 类型带回 core，也不让 blk 依赖 FUSE。
- Flush、Fsync、FLUSH 与 FUA 必须按明确的持久化边界映射，不能只为了基准成绩提前应答。
- 新导出协议直接复用共享引擎，确有不同语义时先说明边界，再扩展必要接口。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/... ./fs/core ./cmd`；协议或持久化变化配套实际读回和重开验证，并更新 `codemap/` 流程。
