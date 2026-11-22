# 集群公开组件

基础包 `github.com/lfhy/compactfs/fs/cluster` 直接提供 WebSocket RPC、角色身份、HMAC/STS、节点 Registry 和持久代数/撤销门禁。调用方按职责直接导入所需子包；父包不导入子包，也不转发其 API。

| 公开导入路径 | 包名 | 职责 |
| --- | --- | --- |
| `github.com/lfhy/compactfs/fs/cluster/auth` | `auth` | 独立账号库、资源策略与精确签票 |
| `github.com/lfhy/compactfs/fs/cluster/authority` | `authority` | Meta/Auth共用应用WAL、确定Apply、quorum门禁与共识适配 |
| `github.com/lfhy/compactfs/fs/cluster/placement` | `placement` | RF3位置索引、对象发布、修复和再均衡 |
| `github.com/lfhy/compactfs/fs/cluster/files` | `files` | 远程core.Access、文件会话与传输计划 |
| `github.com/lfhy/compactfs/fs/cluster/writerlease` | `writerlease` | 持久范围 Writer Lease、epoch 与 FenceAll |
| `github.com/lfhy/compactfs/fs/cluster/backup` | `backup` | 协调镜像、manifest及离线恢复 |
| `github.com/lfhy/compactfs/fs/cluster/data` | `data` | 不可变对象HTTP流、完整性与签名回执 |
| `github.com/lfhy/compactfs/fs/cluster/gateway` | `gateway` | 对等发现、服务租约与HTTP/WS转发 |

Meta 和 Auth 各自组装独立共识组。`authority` 持有应用日志，通用加权协议与Raft WAL由独立的 [utils/raft](../../utils/raft/AGENTS.md) 拥有；[fs/replica](../replica/AGENTS.md) 适配本地 [fs/meta](../meta/AGENTS.md) 事务引擎。文件语义与元数据事务、对象位置与对象传输保持独立职责。

部署入口见[加权Raft部署](../../docs/weighted-deployment.md)，开发约束见[本层指南](AGENTS.md)。上述包路径调整保留网络字段和持久schema版本；Auth新编码的Gob类型描述随包名变化，旧payload仍按原字节校验并重放，不能据此宣称所有编码字节相同。
