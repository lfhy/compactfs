# cmd/gw：对等网关命令

继承[命令层约定](../AGENTS.md)。`New` 返回真实 `gw` 命令，拥有服务启动和join，
不导入其他真实命令包。配置直接用顶级 `conf`，连接所有权及地址用 `cmd/cluster`。

- `command.go` 的join让当前-gw与目标形成对等集群；peers只保存到当前端口实例配置，
  保留其他字段、0600原子发布和跨进程锁。配置层次及端口选择遵循conf原生flags解析。
- `clustergateway.New/Run/Close`拥有发现与转发；gateway没有长期用户或STS签票密钥。
  所有HTTP/WebSocket连接交共享listener拥有，停止先取消/join网关后台再释放gateway。
- 服务发现按物理ID和generation/term记录；Meta/Auth路由不得回退到旧leader，
  指定副本路径允许follower参与复制。发现只提供路由，领导权限仍由服务quorum门禁确认。
- region默认空且不阻止启动；公开网关地址必须是其他主机可达的advertise，
  wildcard listener需要显式advertise。public service前缀只由owner网关剥离。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/gw ./cmd/cluster`；连接、取消及发现追加race。
