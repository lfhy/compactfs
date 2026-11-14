# 名称页直接收集验证（2026-11-15）

在固定栈 AVL 遍历落地后，`ReadDirNames` 仍通过 `directoryAfter` 的函数回调逐项生成 `DirectoryItem`。本步增加专用直接收集路径，保留同一名字游标、不可变 `Kind`、页上限、逐项 context 取消检查和空页不分配语义；完整属性页 `ReadDirPageSnapshot` 继续使用原回调路径。

## RAM 基准

仍使用 `BenchmarkDirectoryRAMNames`，100,000 个文件、256 项页、起点0/50,000/99,744。对照是前一步固定栈版本的三次运行，候选是直接收集版本的三次运行；两组均为 `CGO_ENABLED=0 GOWORK=off`、同一 Xeon Gold 6336Y、Go 1.26、`MemoryEngine` 预加载。计时仅覆盖 `Namespace.ReadDirNames`。

| 起点 | 固定栈原始 ns/op | 直接收集原始 ns/op | 固定栈中位数 | 直接收集中位数 | 变化 | 分配 |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 0 | 4305, 4395, 4577 | 3645, 3746, 3754 | 4395 | 3746 | −14.77% | 9472B / 1 |
| 50000 | 4854, 4876, 4911 | 4065, 4112, 4116 | 4876 | 4112 | −15.67% | 9472B / 1 |
| 99744 | 4816, 4876, 4926 | 4042, 4052, 4080 | 4876 | 4052 | −16.90% | 9472B / 1 |

直接收集路径保持了既有名称、inode、Kind 和页边界校验。现有 `TestDirectoryNamesValidationOwnershipAndNoStorage` 还验证了非空页只分配结果 slice、EOF 页零分配、调用方修改结果不会污染索引；目录分页取消和 accepted-update 测试通过。

## FUSE 回归和边界

真实 Linux FUSE `TestMountedDirectoryNoGaps` 继续通过 bbolt、Pebble、native 三种引擎的默认 READDIRPLUS 与显式 READDIRPLUS_AUTO 六个挂载实例；10,000 个文件的 cookie 遍历无缺项、重复项或错误。该回归命令为：

```bash
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off \
  go test ./export/fuse -run '^TestMountedDirectoryNoGaps$' -count=1 -v
```

没有改变写入索引、TTL、缓存或持久化确认边界。RAM 名称页收益尚未拆分 FUSE 内核往返，不能直接写成 XFS 端到端吞吐；完整仓库测试、vet、构建和相关 race 子集在提交前运行。
