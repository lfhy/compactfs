# 独立 Auth

`clusterauth` 将离线身份查询和 STS 签发放在独立进程中。Meta 继续决定访问权限、版本租约和 RF3 布局，然后通过已认证的服务连接提交精确 grant；Data/compute 继续在本机验证票据与持久 epoch 门禁。Auth 不拥有文件元数据，也不参与 Meta 的复制协议。

| API | 职责 |
| --- | --- |
| `NewServer(Config{Identity: authConfig, StatePath: path})` | 校验 Auth 角色、构造签票器，并独占持久代数库 |
| `Server.ServeHTTP` | 在 `/v1/auth/control` 提供 WebSocket 控制 RPC |
| `Server.Close(ctx)` | 取消并等待 RPC，随后释放状态文件；超时可重试 |
| `NewClient(ClientConfig{Endpoint, RPC, Epoch, Incarnation, Timeout})` | 接受 Auth/Gateway base URL 或完整控制 URL，使用 Meta 服务身份 |
| `Client.Lookup(ak, securityToken)` | 仅查询未过期长期身份，拒绝非空 token |
| `Client.Issue(ctx, originAK, grant)` | 以原始客户端 AK 请求签发已批准 grant，不自动重放 |
| `Client.Close()` | 取消并等待调用和握手，关闭共享连接 |

RPC 节点身份固定为 `auth`；客户端会覆盖普通 Meta 角色文件中的 RPC NodeID。`identity.lookup` 和 `token.issue` 仅允许 `meta` 角色，普通文件客户端无法直接查询身份密钥或提交任意 STS 请求。服务身份和 Gateway 路由均不能替代最终 Data 的授权检查。

可选静态多用户配置沿用 `cluster.Config` 的 namespace catalog：`Lookup` 返回身份登记的 NamespaceID，`Issue` 再核对原始 AK 的归属、有效期和 client/reader 权限。多组 AK 可共享同一 Principal/NamespaceID，但不能用可重名的 Principal 替代 AK 请求签票；只有旧默认模式的唯一 Principal 与后台唯一 Meta 服务身份保留兼容调用。Meta 服务可为已登记空间提交明确 scope，普通身份不能跨空间。非默认空间票据使用 version 2，namespace 参加 MAC；旧 Data 拒绝该版本。Auth 不决定 grant 的对象或卷是否对应已提交文件，这仍是 Meta 和目标节点的职责。

状态文件沿用现有 bbolt 依赖，持久记录集群 ID、epoch 和 incarnation。运行中的服务只接受与启动配置完全一致的代数；请求者无法提升它。手动提升或灾备恢复后，需要将 Auth 配置显式更新至新的 Meta epoch/incarnation，并使用同一个状态文件重启。旧配置回退、同 epoch 不同 incarnation、其他集群或无 Auth 标记的已有数据库都会被拒绝。

该边界不提供 Auth 自动选主或在线密钥管理。Auth 不可用时，新身份查询与新签票失败关闭；已有票据仍受自身期限和 Data gate 约束。Auth 的更新也不替代外部 fencing、Meta 同步 standby 或 Data gate ACK。

客户端使用一个有界的懒连接并发复用 RPC，断线后由下一次显式调用重新连接。`Lookup` 也受缺省五秒超时和 `Close` 取消控制。配置中的 `Timeout` 可以覆盖为一分钟以内的正值。HTTP server、listener 由组装方拥有；Auth 服务拥有升级连接与状态库，结束时先停止入口再关闭服务。

明文身份查询响应包含长期身份密钥，仅适用于既定可信内部网络，不应记录响应内容。独立 Gateway 只转发这些消息，无需持有密钥；公网 TLS 可由入口代理终止。

回归测试使用真实 HTTP/WebSocket 和 bbolt，覆盖服务角色门禁、外部签发结果的本地验证、过期身份、持久代数推进后的旧请求/旧配置拒绝、独占所有权、并发调用、取消、关闭及下一次调用重连。
