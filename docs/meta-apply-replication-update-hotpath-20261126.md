# ApplyReplication marker 事务热路径

`meta.ApplyReplication` 的正常新序列以前先调用 `ReadReplicatedSequence` 开 bbolt read transaction，再开写事务重新读取同一个 domain marker。现在 marker 读取、序号比较、payload 解码、edits 写入和 marker 更新都在一次 `Engine.Update` callback 内完成，正常复制 apply 少一次 bbolt View/事务切换。

幂等和失败边界保持原样：当 marker 已经达到或超过请求序号时，callback 直接跳过 payload 解码和数据修改，但函数仍执行 `syncReplicationApply`；因此旧序号的坏 payload 仍可成功完成同步，先前 Sync 失败仍要求后续重试。新序列的 JSON/schema/操作校验仍在写事务内执行，事务错误不推进 marker，成功返回仍必须经过 native Sync。序列仍由调用方按 Authority 顺序提交，本改动没有批量确认、没有关闭 Sync，也没有降低 RF3/quorum 边界。

`fs/meta`、`fs/replica` 和 Authority 受影响普通/race 测试均通过。该步骤减少本机 bbolt 控制面工作，但尚未形成正式端到端吞吐资格；真实 pprof 的主要成本仍是 Raft/quorum、native Sync 和 RF3/backend。

作为受控 CPU 对照，在同一进程的 `MemoryEngine`、单操作 payload、纯 Go 条件下，临时 A/B harness 的当前路径为约 3.65 µs/op、33 alloc/op；保留旧的 `View` 加 `Update` 顺序约 3.75 µs/op、36 alloc/op（三轮）。这只量化一次本地事务切换和解码路径，不能外推 bbolt fsync、Raft quorum、RF3 网络或正式吞吐。
