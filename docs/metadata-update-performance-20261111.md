# 大文件元数据增量更新：2026-11-11

未启用 raw 写回时，每个 chunk 上传完成曾复制并比较整份文件 manifest；chmod、chown、utime 也经完整 `Get/Update` 或 `Modify` 处理。现在单块发布复用 `Namespace.UpdateFileChunk`，纯属性更新通过 `Namespace.UpdateAttributes` 只写一条 inode 记录。更新既有 chunk 槽位或发布纯属性时，不再复制和 diff 整份 manifest；首次高索引扩展仍需为引用数组分配空间，真正的截断仍处理被删除的范围。启用 history 时，属性入口仍需按原语义保存完整旧版本；本轮基准未开启 history。

单块路径在提交前后保留 active 任务身份检查及每 inode 提交锁，属性路径保留原来的 flush、history、共享 Handle 失效和确认边界。增量发布保留最新名字、权限和其他 chunk；属性失败不会提前污染 staged mtime。文件系统、FUSE、Afero、NBD 和远程 files 继续使用相同 core，不新增 CLI 或 TOML 参数，也不修改卷格式。

实现见 [core/writeback.go](../fs/core/writeback.go)、[core/attributes.go](../fs/core/attributes.go) 和 [meta/attributes.go](../fs/meta/attributes.go)。第一步提交为 `738c060`；第二步基准使用该提交及保存的源码覆盖快照，具体 SHA 与原始结果见 [JSON](metadata-update-performance-20261111.json)。旧源码 `5c841ca` 的独立基准二进制也保留了三轮结果。

## 基准条件

Go 1.26.0，linux/amd64，纯 Go，`GOWORK=off`，同机 `/data1` 的独立临时目录；bbolt 生产 EngineStore，CPU=1，每个案例 20 次，各三轮。manifest 长度为 1、1,024、65,536；sparse 仅首、中、尾槽位有效，full 全部有效。引用声明 4 KiB raw 内容，基准不执行 backend 对象 I/O、压缩或 FPGA 调用。

所有案例使用相同的异步接受边界，计时包括最后的 `Barrier`，确认全部 KV 事务提交；设置 `SyncNever`，**不是每次操作 fsync，也不是文件系统持久吞吐测试**。建库、数据集准备和已提交 inode/chunk 内容校验不计时。不清系统缓存。主机共享；新三轮观察到整机 CPU busy 1.16–1.49%、iowait 0–0.01%，旧三轮没有同步负载采样。

以下是同一新测试二进制内旧/新 API 的三轮中位数，避免跨二进制或跨运行条件拼接；完整样本与范围保存在 JSON。

| 布局 / 65,536 槽位 | 全量单块更新 | 增量单块更新 | 旧属性 Modify | 属性专用更新 |
| --- | ---: | ---: | ---: | ---: |
| sparse，时间/op | 23.33 ms | 3.565 µs | 26.00 ms | 2.258 µs |
| full，时间/op | 29.57 ms | 3.625 µs | 31.97 ms | 2.272 µs |
| sparse，分配/op | 38,808,485 B | 1,726 B | 44,048,345 B | 678 B |
| full，分配/op | 38,810,118 B | 1,723 B | 44,048,664 B | 668 B |

1 槽位 sparse 案例中，全量/增量单块更新为 3.479/1.937 µs，旧/新属性更新为 3.223/1.437 µs；新属性路径在三种 manifest 长度下约分配 668–687 B/op。以上数字说明消除了全量复制和 diff，**不能换算成业务吞吐提升倍数**。

复现：

```bash
mkdir -p /data1/compactfs-meta-bench
CGO_ENABLED=0 GOWORK=off TMPDIR=/data1/compactfs-meta-bench \
  go test ./fs/meta -run '^$' -bench '^BenchmarkNamespaceUpdateManifest$' \
  -benchmem -benchtime=20x -cpu=1 -count=3
```

基准与源码快照位于 `/data1/compactfs-slow-olzjwpfm/meta-update-head-5c841ca-7bh0bg60` 和 `/data1/compactfs-slow-olzjwpfm/meta-update-attrs-7dva4xu_`。profile、临时库与测试二进制没有提交。

## 正确性与诊断边界

双生产引擎 bbolt/Pebble 验证并发单块发布、其他引用更新、硬链接改名与删除 canonical、后续部分覆盖、上传失败及关闭重开。属性回归覆盖 staging 开关、65,536 槽位稀疏文件、pending 写、配额、显式 mtime、socket/FIFO、事务实际写入后回滚，以及异步接受后取消和入参变化。全量测试、vet、纯 Go build、相关 race 和实际内核 FUSE 回归通过。

调查时，上层两路大文件测试已停测，留下的记录显示分配卷复用扫描会查询大量卷属性；数据、客户端写回缓存和日志当时都位于 `/cpfs`。保存的 CPU profile 来自其后的清理阶段，不能据此认定原先约 8 秒的写入停顿全部由 CPFS 或某一个锁造成。短直写探针规模小且存在其他负载，也未作为持续吞吐对照使用。本次确认并修复的是 CPFS 自身的元数据处理成本，业务持续性能仍需在相同数据集与确认边界下复测。
