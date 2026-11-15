# FUSE 回复传输候选筛选（2026-11-16）

本轮针对 profile 指出的 FUSE 回复写路径筛选了两个只改 vendored go-fuse 传输层的候选：为每个请求复用三段回复 iovec scratch，以及 Linux 上为固定的 2/3 段回复直接准备栈上 `unix.Iovec` 并调用 `writev`。两者都保持请求生命周期、回复顺序、错误处理和 FUSE lookup/FORGET 语义不变；没有改变 TTL、目录缓存或一致性门禁。

候选分别通过 go-fuse/export/fuse focused tests、race tests 和纯 Go 构建。短窗口的 100,000 项 fresh raw/local/bbolt 目录对照保留在 [`/data1/cpfs-gofuse-reply-iov-ab-20261116/report.json`](/data1/cpfs-gofuse-reply-iov-ab-20261116/report.json) 和 [`/data1/cpfs-gofuse-writev-ab-20261116/report.json`](/data1/cpfs-gofuse-writev-ab-20261116/report.json)。回复 scratch 的六轮配对中位为 `readdir -0.60%`、`readdir-stat +1.20%`；固定 writev 候选短窗口为 `+2.35%`、`+0.46%`，均不足以证明两个工作负载的稳定收益。

为排除短窗口噪声，回复 scratch 又执行了六轮、每格 1,000,000 项的长窗口对照 [`/data1/cpfs-gofuse-reply-iov-long-ab-20261116/report.json`](/data1/cpfs-gofuse-reply-iov-long-ab-20261116/report.json)：`readdir -4.18%`、`readdir-stat +3.57%`。固定 writev 候选长窗口 [`/data1/cpfs-gofuse-writev-long-ab-20261116/report.json`](/data1/cpfs-gofuse-writev-long-ab-20261116/report.json) 为 `readdir -0.09%`、`readdir-stat -3.09%`。所有样本均完成 100,000/1,000,000 项且错误为零，但两个候选都撤回，主线继续使用当前 go-fuse 回复路径。

局部 `/dev/null` writev 微基准的分配下降不能外推为 FUSE 吞吐提升；当前真实剩余差距仍主要在 Linux FUSE VFS 属性路径和请求调度。后续候选必须同时通过长窗口 `readdir`/`readdir-stat`、正确性及资源清理检查。
