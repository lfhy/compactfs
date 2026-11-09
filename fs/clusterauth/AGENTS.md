# clusterauth：独立身份认证与 STS 签发

继承 [fs 约定](../AGENTS.md)与[根约定](../../AGENTS.md)。

- 只拥有离线身份查询和 Meta 已批准 grant 的签票职责，不读取 namespace/placement，不决定对象布局、inode 版本或写租约。
- NewServer 在打开状态文件前完整校验角色配置；未知协议版本不能创建或修改认证代数库。
- 独立 RPC 位于 `/v1/auth/control`，认证节点 ID 固定为 `auth`。`identity.lookup`、`token.issue` 均要求已认证的 `meta` 角色；客户端、reader 和普通 node 不能查询身份密钥或绕过 Meta 自行签票。
- `identity.lookup` 只接受长期 AK，任何非空 security token 都拒绝；未知或过期身份不能返回。Meta 的外置认证模式必须实际使用该查询，不能让完整静态身份集合短路它。
- 签发必须匹配启动配置中精确 epoch/incarnation。RPC 不能推进代数；部署者显式更新 Auth 配置并重启才能接受新代数。持久状态防配置回退和同 epoch 换 incarnation，启动期间独占 bbolt 状态文件。
- Auth 的代数确认不替代 Meta 双副本确认、外部 fencing 或 Data/compute 的持久 gate。已发 STS 的有效期和节点代数验证继续生效；没有新增 Auth 自动选主或分布式共识。
- 调用者拥有 HTTP server/listener；Server 拥有升级连接与状态库，Close 先排空 RPC 再释放库。RPC close 超时须保留状态所有权并允许重试。
- Client 拥有有界、懒建立、并发复用的 RPC；Close 取消并等待在途调用与握手。调用失败不自动重放 token.issue，下一次显式调用可以重连。Lookup 的缺省超时与 Close 取消同样有界。
- 明文只适用于既定可信网络；身份查询响应含长期密钥，不得输出到日志。Gateway 只转发，不缓存身份密钥或取得签票能力。

- Lookup 保留静态 NamespaceID；Issue 的 principal 参数优先表示原始客户端 AK，签票前通过 Config.AuthorizeGrant 拒绝未知/过期身份、跨空间 grant 及 reader 写入。多用户客户端不能退回 Principal 名称查找；仅唯一 Meta 服务身份可为已登记 scope 签后台 grant。服务保留克隆后的只读身份/catalog，不在线修改用户或 namespace。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clusterauth` 和 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/clusterauth`。覆盖实际 HTTP/WebSocket、客户端拒绝、精确 grant 验证、过期身份、代数恢复拒绝、并发取消与关闭；状态校验失败不得修改已有非 Auth 数据库。
