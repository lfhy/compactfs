# RPC frame MAC hot path (2026-11-26)

`fs/cluster/rpc.go` 的 `frameMAC` 对通常的小 RPC 把 `cpfs-rpc-v1` 的字符串、数字和
`RawMessage` 字段按原有长度前缀顺序装入一次输入 buffer，再执行同一个 SHA-256
HMAC；超过 64 KiB 的 payload 保留流式旧路径，避免复制大 `RawMessage`。字段顺序、
UTF-8 字节、空字段、负数 deadline、错误字段和签名结果均由
`TestFrameMACMatchesByteFields` 与旧 `macFields` 逐字节比对；RPC 资源限制、认证和
确认/持久化边界没有变化。

同一 CPU、纯 Go、`CGO_ENABLED=0 GOWORK=off`，`go test ./fs/cluster -run '^$'
-bench '^BenchmarkFrameMAC' -benchtime=2s -count=5` 的受控 microbenchmark：旧实现
约 2.106–2.124 us/op、864 B、36 alloc/op；新实现约 1.291–1.325 us/op、832 B、
8 alloc/op。同一测试文件中的 `legacyFrameMAC` 与 `frameMAC` 子基准在同一工作树运行；该 A/B
只测本地 HMAC CPU 与分配，不代表 Meta/Data 端到端吞吐、网络、Raft、RF3、fsync
或正式性能资格。
