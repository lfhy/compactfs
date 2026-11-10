# cmd/mount：FUSE 挂载命令

继承[命令约定](../AGENTS.md)。

command.go 解析共享 MountConfig 后管理真实 FUSE 挂载；先打开存储并通过 storage.Export.StartDiagnostics 显式启动本地诊断，再调用FUSE Mount，二者就绪后才报告成功。诊断启动失败不进入挂载；FUSE失败由Export.Close清理诊断，并先stop/join诊断再释放引擎。daemon*.go 用 re-exec/Setsid 保存完整 argv、cwd、环境，并用专用 FD 等待挂载成功。显式 -c 默认 daemon，foreground 可覆盖。失败/超时只回收本次启动的子进程；生成覆盖项必须插在第一个 -- 前。auto-mount 仅在实际挂载成功后发布 cron。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/mount`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
