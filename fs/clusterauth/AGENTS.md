# clusterauth：独立身份认证与 STS 签发

继承 [fs 约定](../AGENTS.md)与[根约定](../../AGENTS.md)。

- 拥有身份/namespace 账号目录、资源策略和 Meta 已批准 grant 的签票职责，不读取文件 namespace/placement，不决定对象布局、inode 版本或写租约。
- NewServer 在打开状态文件前完整校验角色配置；未知协议版本不能创建或修改认证代数库。
- 独立 RPC 位于 `/v1/auth/control`，认证节点 ID 固定为 `auth`。`identity.lookup`、`token.issue` 均要求已认证的 `meta` 角色；客户端、reader 和普通 node 不能查询身份密钥或绕过 Meta 自行签票。
- `identity.lookup` 只接受长期 AK，任何非空 security token 都拒绝；未知或过期身份不能返回。Meta 的外置认证模式必须实际使用该查询，不能让完整静态身份集合短路它。
- 签发必须匹配启动配置中精确 epoch/incarnation。RPC 不能推进代数；部署者显式更新 Auth 配置并重启才能接受新代数。持久状态防配置回退和同 epoch 换 incarnation，启动期间独占 bbolt 状态文件。
- Auth 的代数确认不替代 Meta 双副本确认、外部 fencing 或 Data/compute 的持久 gate。已发 STS 的有效期和节点代数验证继续生效；没有新增 Auth 自动选主或分布式共识。
- 调用者拥有 HTTP server/listener；Server 拥有升级连接与状态库，Close 先排空 RPC 再释放库。RPC close 超时须保留状态所有权并允许重试。
- Client 拥有有界、懒建立、并发复用的 RPC；Close 取消并等待在途调用与握手。调用失败不自动重放 token.issue，下一次显式调用可以重连。Lookup 的缺省超时与 Close 取消同样有界。
- 明文只适用于既定可信网络；身份查询响应含长期密钥，不得输出到日志。Gateway 只转发，不缓存身份密钥或取得签票能力。

- bbolt schema 2 分表保存类型化版本记录（header、namespace、credential、revocation），旧单代数库在单事务内迁移并删除旧 marker；启动 JSON 只首次 seed，已有库不能被旧 JSON 覆盖或复活删除/禁用的 AK。最多 64 个空间、8192 个 AK（含墓碑），禁用与删除保留单调 revision。
- 数据库事务成功后才发布 atomic.Pointer 不可变身份快照；Lookup/Issue 不读数据库。每次 RPC 都重新检查当前调用方，旧 admin/meta 控制连接不能绕过撤销。列表和 Catalog 无 SK，只有 meta-only Lookup 与首次 create/rotate 返回密钥。
- Lookup 保留 NamespaceID/Revision；Issue 的 principal 参数优先表示原始客户端 AK，签票前拒绝未知/禁用/过期身份、跨空间 grant 及 reader 写入。用户票覆盖 OriginAccessKeyID/CredentialRevision（version 3），后台唯一 Meta 服务身份的票不绑定用户撤销；Meta 必须自行验证后台操作。禁用/删除/轮换以及 namespace 开关与撤销 feed 同事务提交；Data 的即时拒绝还需运行层同步持久 gate ACK，不能以修改 Auth DB 代替。
- 管理 RPC 仅 admin；Catalog/撤销 feed 允许 meta 或 admin。SetCommitter 的 prepare 不持有写事务，Apply 确认持久化后发布快照；配置 Gate 对普通请求失败关闭，仅已认证 meta 的 authority.* 可交给 Other 做复制。
- Snapshot 包含全部秘密与代数，只交给受保护的 writer；SnapshotFile 仅离线独占库。Restore 拒绝既有/符号链接目标并校验图像，普通灾备必须更高 epoch 和新 incarnation；ReplicaRestoreExactGeneration 只用于同代数、尚被 fencing 的新 standby，不能作为灾备激活。恢复保留节点签票密钥，不从旧 JSON 重建。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clusterauth` 和 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/clusterauth`。覆盖实际 HTTP/WebSocket、客户端拒绝、精确 grant 验证、过期身份、代数恢复拒绝、并发取消与关闭；状态校验失败不得修改已有非 Auth 数据库。
