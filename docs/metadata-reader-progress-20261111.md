# 元数据提交等待与 RAM 查询解耦

本步修复确定的锁范围问题：`UpdateAttributes`、`UpdateFileChunk`、`ReplaceChunk` 等待引擎接收更新时，继续持有 Namespace 的全局 `mu`。真实 bbolt 队列满时，一个文件的提交反压会阻塞其他文件的 RAM 查询。

修改保留 `mutationMu` 跨准备、引擎接收和发布，保持修改顺序；`mu` 只用于读取旧条目和短暂发布。等待期间，`LookupAttr`、`GetChunk`、`Get` 可以读取完整旧状态。成功接受后才发布新属性或修改 chunk slice；同步事务回滚、接受前取消和拒绝均不发布。`ClearChunks` 补上相同修改门禁，否则它能在准备/发布之间改动引用，造成丢更新或引用复活。

本步没有解除写者之间的串行、目录分页屏障或 SetAttr 的数据排空，没有改变 queue acceptance、CAS、退休引用和显式 Sync 的边界。ClearChunks 自身的同步事务仍持 RAM 锁，本步仅修复三条高频增量路径。

## 测量与验证

[原始证据摘要](metadata-reader-progress-20261111.json)保留产品基线、补丁/源码/二进制 SHA、同一 probe 源码和前后样本。产品基线为 `738a4f5`；后续 xfstests 工具提交没有改变这几条产品路径。

在新隔离目录的真实 bbolt 中暂停 writer 回调 50 ms、填满实际 512 条队列，再分别发起属性、单 chunk 和 CAS 更新。每例同时查询无关 inode，三例共九次查询：

| 指标 | 修改前 | 修改后 |
| --- | --- | --- |
| RAM 查询耗时范围 | 50.227–50.264 ms | 0.409–19.565 µs |
| writer 仍暂停时完成的查询 | 0/9 | 9/9 |
| Barrier 后 Namespace 重新加载校验 | 通过 | 通过 |

**这是注入反压后的读可用性验证，不是业务吞吐、持续尾延迟或瓶颈占比测量。** probe 在同一个 live engine 上重新加载 Namespace；单测另外覆盖 bbolt/Pebble 的同步事务成功/回滚/取消、Sync 后关闭数据库再重开。

新增边界测试覆盖真实满队列、同 inode 与无关 inode 的完整旧状态、原生事务失败不发布、并发打洞不绕过门禁、旧 CAS 不复活已打洞引用、双 CAS 仅一个胜者。原三 API 实现会在读进展测试失败；只撤销 ClearChunks 门禁也会在两种引擎的并发测试失败。

集成后的全量 `go test ./...`、`go vet ./...`、纯 Go 构建，以及 meta/core/quota/blk 的 race 均通过。相关源码 SHA 与独立工作树验证一致。

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta \
  -run 'TestMetadataReadersProgress|TestClearChunksWaits|TestConcurrentChunkReplacement'
CGO_ENABLED=1 GOWORK=off go test -race ./fs/meta ./fs/core
```

验证没有访问生产挂载或调整磁盘/缓存。后续正式对照仍需测量无拥塞和混合读写下的收益；这项修复不能代替时间戳、打开删除等 [xfstests 兼容问题](xfstests-metadata.md)的实现。
