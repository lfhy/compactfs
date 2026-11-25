# Request signature text-field hot path (2026-11-26)

`fs/cluster/auth.go` 的 `requestMAC` 原来把每个 HTTP/签票字段先转换成独立的
`[]byte`，再交给长度前缀编码。现在 `macTextFields` 一次分配完整的长度前缀输入
缓冲区，直接复制 string 内容后执行同一个 SHA-256 HMAC。字段顺序、长度编码、
label、密钥和签名输出没有变化；`macFields` 仍用于带二进制字段的 RPC/frame 路径。

当前包内微基准（同一 CPU、纯 Go、临时 benchmark，三次连续运行）观察到：

| workload | before | after | allocation |
| --- | ---: | ---: | ---: |
| `requestMAC` | 1.814–1.819 µs/op, 792 B, 27 alloc | 1.287–1.293 µs/op, 768 B, 8 alloc | 约 29% wall、19 alloc |
| `VerifyRequest` | 12.930–13.008 µs/op, 3952 B, 73 alloc | 12.346–12.417 µs/op, 3912 B, 54 alloc | 约 4–5% wall、19 alloc |

基准只覆盖本机认证 CPU 分配，不代表 Data fsync、RF3、quorum、网络或端到端吞吐。
`TestMacTextFieldsMatchesByteFields` 用空串、ASCII 和 UTF-8 字段逐字节比较新旧
编码；现有凭据过期、节点/操作/对象范围和请求篡改测试继续覆盖认证边界。
