# Lookup 关闭文件内联快路径（2026-11-15）

本步在 `fs/core/access.go` 的 `FileSystem.Lookup` 中内联了一个已有语义的常见分支：`namespace.LookupAttr` 已返回完整属性、没有 staging 状态、inode 是普通文件且 `openHandleCount` 为零时，直接返回该 `meta.Entry`。其他情况仍调用 `currentAttr`，包括目录、待写属性、打开句柄和错误路径。返回前没有新增查询或状态；上下文取消、硬链接的 Parent/Name、权限、TTL、写回确认和持久化边界均保持原行为。

核心 RAM 基准使用现有 `BenchmarkLookupAttributes`，单 CPU、`-benchtime=300ms -count=6`，基线与候选各六次交错测量。closed-file 的中位延迟由 **137.9 ns/op** 降至 **108.6 ns/op**（约 **21.2%**），两者均为 **0 B/op、0 allocs/op**；directory 为 **136.4 ns/op → 136.6 ns/op**，说明优化只覆盖目标分支，没有把目录路径收益混入结论。

端到端验证使用同一个 `/data1/cpfs-known-parent-bench-20261115/baseline-volume` 的 `flat-100k`（100,000 个文件），raw、4 MiB chunk、local worker、`--metadata-backup=false`，每次用新 daemon 和 FUSE 挂载；宿主页缓存和设备状态保持一致，没有清空全局缓存。`readdir` 和 `readdir-stat` 各执行 24 次（3 组 × 8 次基线/候选交错），单并发、每次 100,000 项，所有样本 `errors=0` 且完整性检查通过：

| 工作负载 | 基线中位数（项/s） | 候选中位数（项/s） | 变化 |
| --- | ---: | ---: | ---: |
| `readdir` | 242,878.795 | 243,297.680 | +0.17% |
| `readdir-stat` | 288,291.230 | 291,428.285 | +1.09% |

端到端变化处于本机 FUSE/内核调度噪声范围，因此只把它作为低风险 core 热路径优化，不能宣称 FUSE 元数据已经达到 XFS，也没有改变 FUSE 缓存或一致性策略。后续若要继续缩小差距，应优先针对报告中逐项 bridge child 登记和协议往返，而不是扩大此分支的适用条件。

## 复现与校验

候选源码构建产物为 `/data1/cpfs-lookup-hotpath-final.bin`，SHA-256 为 `be8cf59fac0ec7317bf2df530b2998315aac8fb03c2c2b1bf935c91a9acde6c1`；基线 `/root/compactfs/bin/compactfs` 的 SHA-256 为 `8f8a1d62c610f87b2acce08e6f3c693da247a34b955cb431859f323b2477c6f1`。本步没有操作生产 `/cpfs`。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/core -run 'TestLookup|TestTimestamps|TestOpen|TestAttr' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/core -run 'TestLookup|TestTimestamps|TestOpen|TestAttr' -count=1
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o /data1/cpfs-lookup-hotpath-final.bin .
```

以上受影响包测试、race、全仓测试、vet 和构建均通过。RAM 基准仅用于确认分支成本；FUSE 数字使用真实挂载和相同 100k 数据集，不能用 RAM 数字替代端到端性能。
