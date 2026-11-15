# READDIRPLUS child 索引容量提示验证（2026-11-15）

本步在 go-fuse bridge 增加了一个只影响分配的容量提示：compactfs 在目录句柄第一次收到 READDIRPLUS 时读取 Namespace 的当前目录项数量，调用 bridge 的 `ReserveChildCapacity` 预留父 inode 的确定性 child slice 和 name map。提示不建立快照，也不改变遍历顺序、Node/lookup/FORGET 引用、属性来源或错误路径；目录计数失败时继续原来的逐项登记路径。容量上限为 1,048,576 项，避免异常大小提示一次分配无界内存。

RAM 微基准用 100,000 个已构造 child，逐项执行原有 `inodeChildren.set`：未预留为 19.75–20.23 ms、22.67 MB、101,102 次分配；预留为 10.43–10.71 ms、8.30 MB、100,260 次分配。该基准只覆盖 child index 的内存构建，不代表 FUSE 或持久化吞吐。

真实回归使用 `/data1/cpfs-known-parent-bench-20261115/baseline-volume/flat-100k`，每次 fresh 挂载后用 `bin/benchmark-metadata` 对 100,000 项执行一次 `readdir` 和一次 `readdir-stat`。挂载条件固定为 raw、4 MiB、local worker、metadata backup 关闭、`--kernel-metadata-cache=false`，不执行全局 drop-caches；8 对样本按 base/candidate、candidate/base 交错。原始命令为：

```bash
python3 -u /tmp/ab-childreserve.py
```

基线二进制是 `/root/compactfs/bin/compactfs`（SHA-256 `d3cbadf794b3b6dbe49ee0f46e5fe5c4703c721b244ddafba557795936ce9e71`），候选构建于隔离 worktree（SHA-256 `ccfc31aeaa9b09907c4c94c7e9b1df29dcbe32ab1e77e77d06e0b3fc04c90891`）。原始样本（项/s）如下：

| 操作 | 基线 8 次 | 候选 8 次 | 中位变化 |
| --- | --- | --- | ---: |
| `readdir` | 275301 / 281501 / 283217 / 267933 / 280888 / 275074 / 278158 / 265557 | 290576 / 295026 / 292074 / 292738 / 278197 / 289601 / 289603 / 294657 | **+5.27%** |
| `readdir-stat` | 319583 / 325308 / 325842 / 304590 / 322926 / 320435 / 323163 / 293053 | 324783 / 325057 / 324562 / 326442 / 303428 / 324665 / 325388 / 326047 | **+1.01%** |

两种操作均完成 100,000 项且错误为 0。`readdir` 的正向变化超过本步 3% 的采用门槛，`readdir-stat` 只约 1%，因此这项改动只能作为有限的首次目录填充优化，不能宣称解决 FUSE identity/bridge 往返瓶颈，也不能宣称达到同机 XFS。容量提示依赖本地 Namespace 的当前计数；其他 Access 或计数错误时不会改变原路径。后续若目录规模与内存预算不适合，可关闭该提示而不影响协议语义。
