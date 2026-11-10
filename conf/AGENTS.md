# conf：公共 CLI 配置与持久发布

继承[根开发约定](../AGENTS.md)。本包供根命令、各命令及共享组装组件单向复用，
不导入命令实现、存储配置或集群运行时，不打开卷或启动服务。

- `paths.go` 拥有当前用户的默认配置路径、用户目录展开、容量解析、单次调用的
  `GatewayOptions` 和新文件的 0600 原子 NOREPLACE 发布；目录创建与同步使用 utils。
- `service.go` 用 `github.com/lfhy/flag` 的原生 ConfigFiles 合并默认值、全局、服务公共、
  端口实例、显式 `-c` 与 CLI。构造不读取文件；调用方注册全部实际 flags 后才调用 Parse。
  `-c=` 禁用所有文件，实例不能改写选择它的端口。help 不因坏配置失败。
  Supervisor 可用完整子命令 schema 调用 Select，仅确定路径与端口而不修改子命令值，
  再用 GlobalPath/PublicPath/InstancePath 解析自身 flags；不能复制一套选择规则。
- `options.go` 从实际 FlagSet 的布尔类型和别名判断参数边界；字符串参数值即使形如
  `-gw`/`--help` 也不能当成另一个选项。尊重 `--`，不维护 storage 参数副本。
  ConfigArguments 和 HelpRequested 复用同一实际 schema 的边界规则。
- `url.go` 拥有 HTTP(S) 服务地址规范化；保留路径前缀，拒绝凭据、query 与 fragment。
- `peers.go` 仅重写选中实例的 gateway.peers，真实跨进程锁内读取最新 TOML、保留其他
  设置，并通过 0600 临时文件、Sync、rename 和 SyncDir 发布。不能跟随已有配置或锁符号链接。
- `cli.go` 拥有配置输出命令共用的显式路径选择、安全创建、容量展示和 -- 前参数覆盖；不选择或执行具体命令。`output.go` 预检输出不能覆盖已有路径，真正发布仍使用 WriteNew 或拥有流式原子发布的调用方。
- `global.go` 执行全局网关参数预处理；实际 storage flags schema 由调用方注入，不能反向
  导入 storage 或根 cmd。默认网关不把本地卷自动变成远程卷。

验证：`CGO_ENABLED=0 GOWORK=off go test ./conf ./cmd/... ./utils`。
参数/配置变化覆盖覆盖顺序、别名、help 与值边界；并发发布及锁变化追加
`CGO_ENABLED=1 GOWORK=off go test -race ./conf ./cmd/... ./utils`，并保留真实子进程锁测试。
