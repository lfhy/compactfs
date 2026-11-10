# gateway：对等发现与流式转发

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

- Gateway 之间是对等成员；Join 交换双方状态，反熵使后续成员和服务传播，不形成父子 upstream 树。成员关系不参与 Meta 仲裁、选主或一致性。
- Service 是服务进程主动续约的 origin/version/expiry 租约；交换状态不得延长到期时间，服务租约不从持久成员文件恢复。对端到期、重启和暂停不能永久复活旧路由。
- 一个 mesh 只绑定一个 ClusterID。Meta/Auth 路由只接受明确 leader，按 authority Epoch、Raft Term 顺序选择。每种服务保留已观察最高代数，即使对应 follower 租约到期也不回退旧主；反熵传播该 floor，StatePath 可持久化，OnPeers 只保存成员。服务本身仍须验证 quorum，隔离网关无法凭空获知更高 term。
- 跨网关由 service.Owner 转发到归属网关，本地才剥离 `/nodes/{ID}` 并转至服务；保留原有对象认证，不取得 client SK 或签票权。请求不自动重放，hop history 有界且拒绝自环。
- 管理接口面向可信内网。默认无认证；可配置共享 mesh key，key 不随应用请求转发。此处不提供公开互联网管理认证、TLS 或密码学服务注册证明。
- Peers 是启动种子，失联不阻止启动；StatePath 或 OnPeers 负责持久化成员。OnPeers 在锁内串行调用，禁止重入 Gateway，失败拒绝本地成员更新。不可同时配置两种持久化。
- Gateway 拥有反熵循环和 transport；调用者拥有 listener/HTTP server 及升级连接。Run/Close 等待后台交换退出，HTTP 转发遵守取消。不要在没有 listener 关闭所有权的情况下声称 Close 会结束 WebSocket。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/gateway`，并运行该包 race。使用真实 HTTP 覆盖三网关对等传播、租约过期、持久化与失败、不同集群拒绝、WS 转发、取消及循环。

- Meta/Auth 以物理副本 ID 注册，续租从实时状态读取角色和 term；不能把启动配置里的 leader 永久重发。gossip 合并先比较 epoch/term，再比较 owner 的版本时间；旧墙钟较大不能覆盖高 term。未观察 authority 的纯 upstream 代理保留原行为，已观察 follower/更高代数但没有 leader 时返回不可用。
- ServiceEndpoint 的 `/v1/services/{kind}/{physicalID}` 只在 owner 剥前缀，定向RPC允许 follower 但不替代其端到端认证；未知目标不回退默认leader。配置mesh key时跨GW签方法/路径/查询/目标/hops/时间，不读取body，进入应用前删除所有mesh凭据。Region只是可继承的标签，同区排序不得越过epoch/term或把follower作为leader。
