# 目录页取消探针筛选（2026-11-16）

本轮把 `fs/meta` 有序目录遍历中逐项的 `context.Context.Err()` 接口调用改为页开始缓存 `Done` 通道、逐项 `select` 的轻量探针。探针仍在入口、每个条目和页末检查取消，并在通道关闭时返回原 context 错误；没有放宽取消边界。

第一版同时覆盖属性页和名字页，六轮 fresh FUSE 收据为 [`/data1/cpfs-contextprobe-ab-20261116/report.json`](/data1/cpfs-contextprobe-ab-20261116/report.json)：`readdir` 中位 **−0.79%**（0/6 胜），`readdir-stat` 中位 **+2.73%**（5/6 胜）。为避免名字页的负面影响，第二版只保留属性页探针，收据为 [`/data1/cpfs-contextprobe-full-ab-20261116/report.json`](/data1/cpfs-contextprobe-full-ab-20261116/report.json)：`readdir` 中位 **−0.30%**（3/6 胜），`readdir-stat` 中位 **+0.50%**（3/6 胜）。两组均使用同一 `/data1` 100,000 项 raw/local fresh 挂载、`kernel-metadata-cache=false`、两遍完整项校验，错误为零。

RAM `BenchmarkDirectoryRAMPage` 只显示约 1.3% 的噪声范围变化，`DirectoryRAMNames` 基本不变。收益没有传递到两个 FUSE 工作负载，候选已撤回，当前源码继续使用原逐项 `ctx.Err()`；取消语义和 FUSE 一致性边界不变。
