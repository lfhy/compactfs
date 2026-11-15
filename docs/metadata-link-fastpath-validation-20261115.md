# Link 闭文件属性快路径验证

## 变更

`Namespace.Link` 成功返回的 `meta.Entry` 已包含本次链接后的属性。`fs/core.Link`
现在仅在没有 raw staging 且没有打开句柄时直接使用该结果；存在 staging 或打开
句柄时仍调用 `Attr` 合并 pending size/time，保持原有可见性和生命周期边界。

## Core 微基准

在同一内存 Namespace、无 staging、无打开句柄条件下，5 次 300 ms 窗口结果如下：

| 路径 | 中位 ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 快路径 | 3,915 | 2,318 | 33 |
| 原第二次 Attr 查询路径 | 4,171 | 2,346 | 33 |

快路径约降低 6.1%。每次都执行相同的 Link 拓扑提交，别名名预先生成，计时不含
初始化。

## FUSE hardlink 对照

同一 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`，raw/4 MiB/local
worker、`metadata-backup=false`、fresh mount；每轮执行 2,000 次 `link+unlink`，
源文件保持关闭，错误为零。基线二进制来自 `f6f86a4`，候选二进制为当前快路径。

| 组 | 基线 ops/s | 候选 ops/s |
| --- | ---: | ---: |
| 0-1 | 26,113 / 26,233 / 26,116 | 25,890 / 25,512 / 26,194 |
| 1-1 | 29,345 / 30,933 / 29,109 | 29,917 / 30,155 / 30,131 |

两组方向相反，端到端没有稳定收益；FUSE 主要成本仍是内核往返、目录项和拓扑
提交。因此该改动只能作为 core 的局部优化，不能宣称 FUSE 或 XFS 达标。

验证覆盖：关闭文件、staging 文件和打开句柄的属性结果，core hardlink 回归；
真实 FUSE 每轮完成 4,000 次 link 和 4,000 次 unlink，全部 `errors=0`。
