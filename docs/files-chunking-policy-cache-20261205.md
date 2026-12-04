# Direct 写窗口复用规范化 chunk policy（2026-12-05）

`fs/cluster/files.Client` 在完成 `VolumeInfo.Format.Validate` 后一次性规范化不可变的 chunking policy。后续 direct 写窗口直接复用该值；手工构造的测试 Client 仍走原有 Normalize fallback。重连要求远端 `Format` 与 baseline 完全相等，因此缓存不会跨卷或跨格式复用。

这只减少客户端每个 direct window 的字符串/边界规范化 CPU，不改变 chunk hash、RF3 PUT、Lease/Fencing、Authority/CAS、native Sync、mapping publication 或确认边界。新增回归验证 cached 与 fallback policy 完全相等。

在当前 Go 1.26 amd64 上的包级 micro（`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/files -run '^$' -bench '^BenchmarkChunkingPolicy' -benchmem -count=3`）为：

| 路径 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 每次 Normalize | 25.63 / 25.60 / 25.65 | 0 | 0 |
| 缓存复用 | 3.379 / 3.383 / 3.377 | 0 | 0 |

这是局部 CPU micro，不是端到端文件吞吐、old/current 性能资格或跨机/掉电证据。受影响包 normal 测试通过；后续完整仓库门禁由父提交统一执行。
