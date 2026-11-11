# SPDK 历史归档

SPDK 客户端、独立原生服务、CLI/TOML 入口和专属工具已从当前产品移除。
本地对象通过 Local 使用已有文件系统，独立 XFS 成员可通过 Array 聚合；
仅修改 TOML 不能把旧原生日志转换为 Local 对象目录。

最终同五盘、同 Array 的三轮对照中，XFS 的 FUSE 持久写更快，读取相近，且省去轮询服务和 hugepage；当前产品据此保留 Local/XFS 路径。
以下报告保留各自实际测试的范围和结论，不代表当前版本仍支持 SPDK。
原始 JSON 不修改，历史 Markdown 的数字、版本与命令保留。

最终取舍、完整三轮及部署证明见[最终同层比较](xfs-spdk-final-comparison-20261111.md)和[JSON](xfs-spdk-final-comparison-20261111.json)。

## 本地源码快照

删除前快照为 `3a2ee132d465e578de91a665e7802a76cd2b217d`。
它用于查看旧实现和工具；复现某份报告时，以该报告记录的源码 revision、
二进制摘要和测试配置为准。无需假定这些本地提交已推送到远端：

```bash
git show 3a2ee13:docs/spdk-backend.md
git show 3a2ee13:native/spdk/README.md
git show 3a2ee13:native/spdk/sidecar.c
git show 3a2ee13:scripts/benchmark-native-backend.go
git show 3a2ee13:scripts/benchmark-native-fuse.py
```

同一快照还包含 `fs/backend/spdk.go`、`fs/backend/array_config.go`、
`native/spdk/test_aio.py`、`native/spdk/Makefile`、
`scripts/benchmark-native-mount.go`、`scripts/verify-native-backend.go` 和
`scripts/benchmark-spdk.py`。用相同的 `git show <revision>:<path>` 方式查看。
历史报告中的旧命令针对当时源码；当前保留的 Local/Array 工具为
`scripts/benchmark-array-backend.go` 和 `scripts/benchmark-array-fuse.py`。

## 保留的报告

| 历史范围 | 报告与原始数据 |
| --- | --- |
| 文件 AIO、轮询与 Local 对象持久化 | [2026-11-05 报告](spdk-20261105.md)、[JSON](spdk-20261105.json) |
| 原生对象、ACK 前缀与导出验证 | [功能验证](native-spdk-validation-20261110.md)、[JSON](native-spdk-validation-20261110.json) |
| 原生多盘聚合、对象 API 与 FUSE | [三轮性能](native-spdk-performance-20261110.md)、[JSON](native-spdk-performance-20261110.json) |
| FUSE 借用回复 A/B | [验证报告](fuse-borrow-validation-20261111.md)、[JSON](fuse-borrow-validation-20261111.json) |
| XFS Array 与原生服务自身多盘聚合 | [历史对照](xfs-array-raid0-performance-20261111.md)、[JSON](xfs-array-raid0-performance-20261111.json) |
| 相同 Array 连接五个 Local 或独立 SPDK 叶 | [同层对照](spdk-array-raid0-performance-20261111.md)、[JSON](spdk-array-raid0-performance-20261111.json) |
| 固定 Go/Array，仅替换原生服务 | [原生优化 A/B](spdk-array-optimization-20261111.md)、[JSON](spdk-array-optimization-20261111.json) |

设备层、对象 API 和 FUSE 分开解释；不同聚合算法、spool、缓存和持久确认边界的
结果不能合并为驱动收益。Go profile 不覆盖原生服务，CPU 样本不表示 wall 等待时间，
物理 NVMe 命令也不等同于 bdev 请求数量。当前性能汇总见[性能入口](performance.md)。
