# FUSE 直接 I/O 验证

2026-11-16 对 go-fuse 的 `/dev/fuse` 请求读写路径做了真实 fresh A/B。baseline 通过 `syscall.RawConn.Read/Write` 回调执行每次请求；candidate 使用同一阻塞 fd 直接 `syscall.Read`/`writev`，并用 `atomic` 引用计数与关闭标志保护 fd 生命周期。passthrough/splice 仍通过 `RawConn`，请求解析、回复 wire、lookup/FORGET、取消和卸载顺序没有改变。

## 测量条件

- 同一 `/data1` 使用独立 fresh FUSE 挂载、Native 元数据（1 ms 异步合批窗口）、raw 数据、4 MiB chunk、local worker、`writeback=false`、`kernel_metadata_cache=true` 和 `metadata-backup=false`。
- 每个样本在新目录创建 20,000 个文件，分别使用单线程和 16 线程；每个挂载完成后执行 `compactfs sync --timeout 10m`，再正常卸载。操作错误、同步失败和资源清理均纳入结果检查。
- 12 个挂载按 baseline/candidate 交错排列，各 6 个样本。原始结果 `/data1/compactfs-directrw-atomic-ab20k.json`，SHA-256 `0b7796659cf347c0f59c5178dc28c76b163ec5a0c802ce4dbfa8a98a07fb8574`。
- baseline 二进制 SHA-256 `cbf06c12ca5bed2e7c403a681aa019b76ce4b56e31bbd6fbc483baeb702dad2e`；candidate 临时二进制 SHA-256 `6e65544f020fa5367631ad04c34539fcada660be9dd73080718b5bfdd30eb320`。
- EAGAIN 回退补齐后的当前主线回归构建 SHA-256 为 `919c572cf6dae9497e362908fb88bed709202b44d3eddc312aedd115416a89b0`；该构建完成三轮 P1/P16 fresh 创建，错误为 0，并正常执行 sync 与卸载。

## 结果

| 并发 | baseline 吞吐中位 | candidate 吞吐中位 | 吞吐变化 | p95 变化 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 14,256.83 ops/s | 14,838.97 ops/s | +4.08% | −8.46% |
| 16 | 18,335.10 ops/s | 18,504.04 ops/s | +0.92% | −2.43% |

12 个样本的创建、`compactfs sync`、卸载和资源清理均成功，操作错误为 0。普通/race FUSE 测试、主项目纯 Go 测试、vet 和 Linux/Darwin/FreeBSD go-fuse `fuse` 包编译均通过。原始直接 fd（未带生命周期保护）的短样本结果未作为采用证据；最终候选使用原子引用保护关闭竞态。

这项改动只降低 daemon 侧每个 FUSE 请求的 Go `RawConn` 回调层开销，不能消除内核 FUSE 往返和 runtime 调度，因此不构成与 XFS 的性能等价结论。
