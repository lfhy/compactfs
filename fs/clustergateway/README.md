# 对等网关发现

`Gateway` 是 HTTP handler，提供对等成员发现、服务租约和流式 HTTP/WebSocket 转发。`Join(A, B)` 让双方互相学习成员；后台交换使第三个网关发现已有成员和服务。服务地址只保存在有界租约中，元数据和数据对象仍由原服务拥有。

```go
gateway, err := clustergateway.New(clustergateway.Config{
    Advertise: "http://10.0.0.1:7420",
    StatePath: "/var/lib/compactfs/gateway-peers.json",
    Peers: []string{"http://10.0.0.2:7420"},
})
// 检查 err；把 gateway 交给已持有 listener 的 HTTP server。
go gateway.Run(ctx)
// 退出先停止 HTTP server 和升级连接，再 gateway.Close()。
```

应用可以用 `OnPeers func([]string) error` 把成员保存到自己的配置文件，替代 StatePath。回调串行执行，禁止重入 gateway；返回失败会拒绝本地更新。种子暂时不可达不阻止启动，Run 会持续尝试连接。服务进程用顶层 `Register` 定期续租，`Discover` 返回当前成员和有效服务。

管理路径为 `/v1/gateway/join`、`exchange`、`state`、`register`、`discover`。默认面向可信存储内网且不认证管理调用；配置同一个 Key 后，管理请求必须携带 `X-Cpfs-Mesh-Key`。该 key 不转发到应用服务。HTTP/WebSocket 的原有 HMAC/STS 认证仍在 Auth、Meta 和 Data 处验证。

- `/v1/auth/*` 转发到独立 auth 服务。
- `/v1/control` 与文件流转发到已登记为 leader 的 Meta；不把 follower 自动升级为主。最高 Epoch 来自 Meta 已有权威，不是 Gateway 选举结果。
- `/nodes/{id}/v1/data/*` 和 compute 路径转发到该服务的归属网关，再剥掉节点前缀连接本地服务。转发不复制请求 body，不重试结果未知的修改。
- `/healthz` 只反映 Gateway 本身可接收请求，不代表 Auth/Meta 已就绪。

成员文件只保存网关地址和 ClusterID；服务过期时间保留原始 owner 时间戳，gossip 不会续命。一个 mesh 拒绝混入不同 ClusterID。租约、成员交换与路由不提供 namespace 一致性、Meta 选主、fencing 或分布式事务；这些仍由 Meta 的原有协议决定。
