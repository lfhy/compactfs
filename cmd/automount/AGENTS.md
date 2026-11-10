# cmd/automount：共享 cron 发布组件

继承[命令约定](../AGENTS.md)。

没有 CLI Command。Prepare 验证已保存配置和 crontab，保存实际程序/cwd/显式 mount 参数；OverrideArguments 在 -- 前强制 daemon 并禁用 auto-mount/new-volume。Update 按绝对配置路径去重、跨进程锁内保留其他 cron 任务，读表失败不能当空表覆盖。shell 引号与 cron 百分号分别转义，拒绝换行/NUL；默认不改 crontab，测试只用替身。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/automount`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
