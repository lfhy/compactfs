# cmd/umount：安全卸载命令

继承[命令约定](../AGENTS.md)。

从配置 fuse.mountpoint 或位置路径选择目标。Linux 核对 compactfs mountinfo 身份和同步期间 mount ID，backend sync 成功后才能卸载，并等待同一挂载进程退出。不使用 force/lazy/kill，不误操作其他程序挂载。诊断请求由 control 复用。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/umount`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。

Linux mount identity accepts both the standard `fuse.compactfs` type and the optional direct `cpfs` type when the source is `compactfs`. This only broadens recognition of mounts created by `--fuse-kernel=cpfs`; sync, mount-ID checks, ownership checks, and the wait-for-daemon lifecycle remain unchanged.
