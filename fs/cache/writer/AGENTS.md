# writer：持久 raw 缓存

继承[根约定](../../../AGENTS.md)与 [cache 指南](../AGENTS.md)。

## 架构与开发思路

- `store.go` 管理容量预留、raw 文件、pin、恢复与 clean 淘汰；`directory.go` 复用分片目录 FD 并合并目录同步。
- Linux raw buffer 是 mmap 页对齐时，`raw_temp_linux.go` 对完整 4KiB 块尝试 O_DIRECT，非对齐尾块、O_DIRECT 拒绝或晚期对齐错误回退 buffered 写；这只避开 page-cache 分配，不改变 `fdatasync`、rename、目录 fsync 或 raw/namespace 确认边界。
- raw 临时文件在 rename 前通过 `utils.SyncFileData` 持久化内容和文件长度；Linux 使用 `fdatasync`，其他平台回退 `File.Sync`。rename 后仍必须完成分片目录 fsync，不能把这条局部优化描述成省略 raw 或目录持久化。
- `journal.go` 提供同一 owner 锁下的有界追加帧文件；预留后才能改变内存，Append 不复制请求到 Go 堆，Sync 建立掉电边界。CRC32C 验证完整帧，重开仅截掉不完整尾帧；Reset 以新 epoch 原子换文件，调用方先持久提交消费结果及 epoch 标记。供 core 的显式 journal 历史模式使用，日志容量单列，不与 raw pin/淘汰混淆。
- 不负责压缩或 backend 上传；由 core 在元数据替换持久化后调用 Unpin。
- 不同 hash 可以并行落盘，相同 hash 合并写入但各等待者的 pin 独立保留；预留必须计入预算并在失败时归还。
- 文件同步、rename 与覆盖该发布的目录同步完成后才返回可恢复数据；合并同步不能遗漏新一代票据。
- 绑定元数据实例防止混用；恢复时核对引用，脏对象不能被空间回收删除。
- PutClean 回填只在空间合适时执行，不与前台脏写争抢全部额度；后端完成后 clean 文件继续作为热缓存。

- `Pin` 给一致元数据快照额外保护已存在 raw；每次成功 Pin 必须在备份成功、失败和取消路径对应 Unpin，不能把临时快照 pin 当成活动命名空间引用。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cache/writer ./fs/core`；覆盖容量耗尽/取消、失败回滚、目录同步、同 hash 并发和重开恢复。约束见[写回说明](../../../docs/writeback.md)。

- AppendReserved 可消费比实际编码帧更大的原文预留；不能把差额遗留为永久 reservation。小帧合并到复用 4 KiB 缓冲做一次 WriteAt，大帧直接写切片，CRC 覆盖实际存储内容，Sync 语义相同。

- Resize在putMu+mu下改变容量，拒绝低于仍pin用量；组装方必须先quiesce并backend drain，缩容不得丢脏数据。

2026-12-15 验证范围收窄：raw 临时文件或同步实现的局部变更默认只运行
`CGO_ENABLED=0 GOWORK=off go test ./fs/cache/writer`、受影响 writer 测试的
`CGO_ENABLED=1 GOWORK=off go test -race`、受影响包 vet/依赖闭包和纯 Go build；
只有改动 core 的调用契约或跨包语义时才追加定向 `fs/core` 测试。不得因为 writer
局部优化重复无关的全仓、固定副本、网络故障或长生命周期矩阵；发布/验收节点另有
明确要求时才扩大范围。真实 GPU FIO 只有在新代码部署后才跑一轮，并记录 SHA、
清理和 StatFS，不把单样本当稳定性能结论。
