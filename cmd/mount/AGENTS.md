# cmd/mount：FUSE 挂载命令

继承[命令约定](../AGENTS.md)。

2026-12-11 可选 `--pprof-listen`（TOML `mount.pprof_listen`）在 `OpenExport` 成功之后、`fuse.Mount` 之前启动 `utils/pprofserver`，只接受 literal loopback IP:port；`--pprof-block`/`--pprof-mutex` 必须同时给出 listener。profile server 的 defer 排在 storage close 之前，先停止接纳并 join handler，再释放存储。该监听仅用于 FUSE 写路径有界诊断，不并入业务端口、不改变存储语义，也不是跨机或正式性能资格。见[工具记录](../../docs/writepath-mount-pprof-tooling-20261211.md)。

command.go 解析共享 MountConfig 后管理真实 FUSE 挂载；先打开存储并通过 storage.Export.StartDiagnostics 显式启动本地诊断，再调用FUSE Mount，二者就绪后才报告成功。诊断启动失败不进入挂载；FUSE失败由Export.Close清理诊断，并先stop/join诊断再释放引擎。daemon*.go 用 re-exec/Setsid 保存完整 argv、cwd、环境，并用专用 FD 等待挂载成功。显式 -c 默认 daemon，foreground 可覆盖。失败/超时只回收本次启动的子进程；生成覆盖项必须插在第一个 -- 前。auto-mount 仅在实际挂载成功后发布 cron。

持有 OpenExport 的本地 writer 锁之后，command 才能为真实 *core.FileSystem 且无 history/staging/direct 的挂载断言 ExclusiveMetadataCache；共享配置的 kernel_metadata_cache 默认 true 只是偏好。远端及不合资格组合保留原 TTL，SDK 不自动获得独占保证，见[本地元数据缓存](../../docs/metadata-kernel-cache.md)。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/mount`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
