# 目录索引迭代遍历验证（2026-11-15）

`fs/meta` 的 `directoryAfter` 原先用递归回调做 AVL 中序遍历。目录页已经由调用方限定为有限条目，递归帧只承担遍历状态；本步改为固定 128 项指针栈的迭代中序遍历，保留按名字的独占游标、页上限、Kind 和 `context.Context` 检查。写入路径、AVL 旋转和索引结构没有变化。

## RAM 基准

使用现有 `BenchmarkDirectoryRAMNames`，100,000 个文件、256 项页、起点为0/50,000/99,744，`MemoryEngine` 预加载，计时只覆盖 `Namespace.ReadDirNames`。基线为改动前同一工作树的三次运行，中位数取每组原始三项；候选为改动后的三次运行。两组均为 `CGO_ENABLED=0 GOWORK=off`、同一 Xeon Gold 6336Y 机器和 Go 1.26。

| 起点 | 基线原始 ns/op | 候选原始 ns/op | 基线中位数 | 候选中位数 | 变化 | 分配 |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 0 | 4904, 4907, 4914 | 4305, 4395, 4577 | 4904 | 4395 | −10.38% | 9472B / 1 |
| 50000 | 5219, 5248, 5275 | 4854, 4876, 4911 | 5219 | 4876 | −6.57% | 9472B / 1 |
| 99744 | 5308, 5353, 5375 | 4816, 4876, 4926 | 5353 | 4876 | −8.91% | 9472B / 1 |

结果页内容、inode、Kind、游标校验与既有 benchmark 相同；没有把分配变化或 RAM 数字转换成 FUSE/XFS 吞吐结论。对应命令为：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^$' \
  -bench 'BenchmarkDirectoryRAMNames/entries=100000' -benchmem -count=3
```

## 挂载回归

Linux 真实 FUSE 回归 `TestMountedDirectoryNoGaps` 使用 bbolt、Pebble、native 三种引擎，分别覆盖默认 READDIRPLUS 和显式 READDIRPLUS_AUTO；每种引擎创建并顺序遍历 10,000 个文件，检查目录 cookie 不丢项、不重项，随后执行属性/xattr 和卸载。候选运行共 6 个挂载实例、0 错误，命令如下：

```bash
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off \
  go test ./export/fuse -run '^TestMountedDirectoryNoGaps$' -count=1 -v
```

本步没有增加目录页缓存、改变一致性或修改持久化确认边界。真实 FUSE 测试是正确性回归，不与历史 100k 首次填充样本混合为端到端性能门；现有 FUSE 往返和 XFS 差距仍需独立测量。
