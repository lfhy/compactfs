# 属性页直接收集验证（2026-11-15）

`ReadDirPageSnapshot` 原先通过 `directoryAfter` 的回调逐项读取 AVL 节点、检查 dentry 映射并复制属性。名称页已经有直接收集路径，本步为完整属性页增加同语义的固定栈收集：每项仍检查 context、验证 `children[parent][name]` 与索引 inode 一致、从 `snapshot.Entries` 取值、清空 `Chunks/Xattrs` 并写入实际父名/别名。

## RAM 基准

使用 `BenchmarkDirectoryRAMPage`，100,000 个文件、256 项页、起点0/50,000/99,744，`MemoryEngine` 预加载。固定栈对照保留 `directoryAfter` 回调；候选使用直接属性收集。两组均为 `CGO_ENABLED=0 GOWORK=off`、同一 Xeon Gold 6336Y、Go 1.26。计时覆盖 `Namespace.ReadDirPage` 的 RAM 页读取。

| 起点 | 固定栈回调原始 ns/op | 直接收集原始 ns/op | 固定栈中位数 | 直接收集中位数 | 变化 | 分配 |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 0 | 24019, 24015, 24459 | 22665, 22967, 23582 | 24019 | 22967 | −4.38% | 49152B / 1 |
| 50000 | 26175, 25921, 26122 | 23944, 24341, 24410 | 26122 | 23944 | −8.34% | 49152B / 1 |
| 99744 | 26598, 26728, 27163 | 24889, 25212, 25387 | 26728 | 25212 | −5.67% | 49152B / 1 |

既有目录测试继续验证索引分歧拒绝、父名/别名、`Chunks/Xattrs` 不泄漏、分页游标和预持久化可见性；取消请求在开始和遍历过程中均返回 `context.Canceled`。空页不创建结果 slice，非空页保持一次结果分配。

## FUSE 回归和边界

`TestMountedDirectoryNoGaps` 在 bbolt、Pebble、native 及默认 READDIRPLUS/显式 READDIRPLUS_AUTO 六个真实 FUSE 实例通过，10,000 项目录 cookie 遍历无缺项、重复项或错误。FUSE 的 `FileSystem` 目前优先使用紧凑名称页，因此本步主要覆盖 Afero/核心属性页调用方；没有改变 FUSE 往返、缓存 TTL、索引写入或持久化确认边界。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta ./fs/core ./export/fuse
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./export/fuse
COMPACTFS_TEST_FUSE=1 CGO_ENABLED=1 GOWORK=off \
  go test ./export/fuse -run '^TestMountedDirectoryNoGaps$' -count=1 -v
```
