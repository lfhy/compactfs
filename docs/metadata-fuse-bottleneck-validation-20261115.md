# 当前 FUSE 元数据瓶颈校准

## 范围

本记录绑定当前提交 `36f34e1a67ce24111486c890774cd5a4ef27a0b4` 和二进制
`1a4624e82d150130ee0ab6ab4aa57fbca2a6af866a8edf102140e982688863ee`。
测试卷为 `/data1/cpfs-known-parent-bench-20261115/baseline-volume`，已有的
`flat-100k` 数据集不重建、不清理；生产 `/cpfs` 没有触碰。两侧均使用同一
`/data1` 文件系统、100,000 个零字节文件、单并发、每项三次连续目录遍历，
FUSE 使用 raw、4 MiB chunk、本地 worker、`metadata-backup=false`。这是当前
基线校准，不是交错资格窗口，不能替代正式 A/B 或宣称 XFS 达标。

## 结果

| 操作 | native XFS ops/s | compactfs FUSE ops/s | FUSE/XFS |
| --- | ---: | ---: | ---: |
| `readdir` | 5,032,386 | 359,594 | 0.071 |
| `readdir-stat` | 652,553 | 297,285 | 0.456 |

命令为：

```text
/data1/compactfs-firstfill-probe-bench -root <dataset> -files 100000 \
  -directories 1 -action readdir -latency=false -repeats 3
/data1/compactfs-firstfill-probe-bench -root <dataset> -files 100000 \
  -directories 1 -action readdir-stat -latency=false -repeats 3
```

两组均报告 `errors=0`、完整 300,000 项。FUSE 首次 batch 延迟约 1.43 ms
（普通目录）和 0.56 ms（带属性），说明剩余差距不在 Namespace 的单次 map
查找，而在逐项协议和 inode 生命周期成本。

## 归因和筛选结论

已有 5 秒 CPU profile 的累计栈仍集中在：

- `rawFileSystem.readDirectory` 约 70.97%；
- `rawBridge.Lookup` 约 64.52%；
- `addNewChild`/`addNewNode` 约 41.94%；
- `core.Lookup` 约 22.58%；
- `Namespace.lookupLocked` 约 19.35%。

100,000 项首次 PLUS 填充约产生 112--115 MiB 累计分配，单个 `Node` 约
368 B。当前 `Namespace.LookupAttr`/`core.Lookup` 已是 0 分配、约 93--103 ns
的 RAM 路径；名称页约 3.9--4.2 us/256 项。把目录索引的一致性检查去掉会
放弃显式损坏检测，不能作为优化。

本轮还验证了 bridge 已链接 child 路径中重复 `setEntryOut` 和超时设置的删减
候选：同卷三轮 fresh 交错中 `readdir` 为 `+0.14%`，`readdir-stat` 为
`-0.38%`，属于噪声，未合入。逐项 Node 构造、identity 注册、lookup 引用和
FORGET 仍必须保持，不能用跳过登记或放宽缓存租约换取数字。

随后做了更大但仍局部的 READDIRPLUS regular-file 轻量 inode 候选：focused
编译、挂载、hardlink、open-unlink、rename 和 dots 回归均通过；同卷三轮交错
为 `readdir +0.48%`、`readdir-stat -2.82%`，没有稳定收益。它还会引入第二种
`Operations()` 类型，影响外部 `*Node` 断言，并在 xattr 路径临时构造 Node，因而
未进入主线。这个结果说明仅减少 Node 保留大小不能解决逐项协议/身份登记成本。

下一项有意义的实现候选是 READDIRPLUS 专用的轻量文件 inode：只在普通文件
首填充中减少完整 `meta.Entry`/`Node` 保留，目录、特殊文件、普通 LOOKUP、硬
链接、FORGET 和属性失效仍走现有契约。它需要单独覆盖 Open/Getattr/Setattr/
xattr 以及 Link target 的语义回归；在完成同卷交错实测前，不进入主线。
