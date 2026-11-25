# Authority credential verification allocation hot path (2026-11-26)

`VerifyCredentials` 现在用 `strings.Cut` 解析 token 分隔符，避免 `strings.Split`
的临时切片；`validateGrant` 对常见不超过 8 个对象的 grant 使用前序线性重复检查，
较大的 grant 仍使用 map 保持 O(n) 校验。token MAC、claims JSON、过期、
AuthEpoch/incarnation、node scope 和权限检查没有改变；这不是缓存，也没有放宽撤销
或 fencing 边界。

单对象 grant 的本机微基准（同一 CPU、纯 Go、三次连续运行）从 9.377–9.434 µs/op、
2552 B、45 alloc 降为 9.284–9.305 µs/op、2520 B、44 alloc。这是认证 CPU 分配的
微小改善，不代表 Data 文件 `Sync`、RF3、quorum、网络或端到端吞吐资格；现有小列表
和新增 9 对象重复列表测试分别覆盖两条重复检查路径。
