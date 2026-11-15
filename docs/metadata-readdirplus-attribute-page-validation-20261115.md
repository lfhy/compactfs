# READDIRPLUS 属性页复用验证（2026-11-15）

当前 READDIRPLUS 目录句柄先取得一页目录名，再为每个名字调用一次
`Node.Lookup`。这会重复读取已经由元数据目录索引可同时返回的属性，并在 FUSE
bridge 中重复承担逐项 Node/identity 登记前的适配开销。本步让 PLUS 使用
`Access.ReadDirectory` 的有界完整属性页；普通 READDIR 仍优先使用紧凑的
`DirectoryNamesProvider`。每个属性页在抓取前保存 coherence stamp，页内项目仍由
bridge 登记 lookup 引用、NodeID 和 FORGET；发生并发修改时属性租约按原规则收回。
这不是长驻目录快照，也不改变 core 的持久化或同步边界。

`directoryHandle` 只保留当前有界页，并在当前 `DirEntry` 旁保存当前 `meta.Entry`。
raw 适配器在 PLUS 中直接填充 `EntryOut`、构造/复用 child，再调用 bridge 的登记
接口；没有完整属性的回退句柄仍走原来的 `Node.Lookup`。因此普通名字扫描、非
compactfs raw bridge、错误页重试、seek、模式切换和 FORGET 契约保持不变。

真实回归使用同一 `/data1/cpfs-known-parent-bench-20261115/baseline-volume` 的
`flat-100k`，每个样本 fresh 挂载，raw、4 MiB、local worker、metadata backup 关闭、
kernel metadata cache 关闭，单并发，100,000 项，`readdir` 与 `readdir-stat` 各一
次。base 为提交 `90f8e77` 的二进制
`75bae0f5f781c951f0b5a8d566ac9b4ac7b28e4ebee72a28b738e22dae98c6ce`，candidate 为
提交 `ba77d8e` 的属性页版本
`3c0b0df92c8e761495fbfd4a121bf7b6cc4a888f42e369635d3c376987e66157`；6 对按
base/candidate、candidate/base 交错。原始样本
（项/s）为：

| 操作 | base 6 次 | candidate 6 次 | 中位变化 |
| --- | --- | --- | ---: |
| `readdir` | 246997 / 255799 / 256269 / 258656 / 254923 / 256938 | 265944 / 256225 / 266286 / 268540 / 258950 / 270036 | **+3.94%** |
| `readdir-stat` | 319718 / 320161 / 319577 / 320596 / 320392 / 318401 | 335214 / 337300 / 334091 / 337888 / 324728 / 336524 | **+4.98%** |

两种操作都返回完整 100,000 项，全部 `errors=0`。Focused 单测验证一页
READDIRPLUS 只调用一次属性页接口、逐项 `Lookup` 为零；纯 Go、FUSE race、
vendored go-fuse race、完整 `go test ./...` 及 `COMPACTFS_TEST_FUSE=1` 的硬链接、
目录无缺口、打开删除/替换回归通过。

这项优化只减少本地/远端 Access 已能提供的属性页上的重复逐名查询，仍需为每项
child 建立内核 lookup 引用；同机 XFS 仍明显更快，不能据此宣称达到 XFS。后续 profile
应继续分离 bridge identity 登记、FUSE 请求调度和内核页填充的剩余成本。
