# Fused whole-file lane and deferred native/WAL coverage（2026-12-10）

本文回答五条线 P1 的第一个问题：`--authority-deferred-native-wal` 是否真的覆盖
当前 10k c8 的 fused whole-file 请求。结论是**覆盖**，但只证明本地 Authority
事务合并，不声称吞吐改善或正式性能。测试为同宿主、进程内三 voter 真实
bolt/Raft/Local 组合，不是产品三进程或跨机。

## 1. 源码事实

`cmd/server/meta_raft.go` 只在 weighted engine 下登记：

```text
RegisterNativeRange(placement, namespace)
RegisterNativeWALSuffix(namespace, writerlease)
RegisterNativeRangeWALSuffix([placement, namespace], writerlease)
```

fused whole-file 请求由两个 RPC 组成：

- `direct.create_data_with_lease_begin_prepare`：create+lease（namespace）后
  begin/prepare，命令形态 `namespace, writer-lease`；
- `direct.publish_commit_close`：唯一内容的新写发布为
  `placement, namespace, writer-lease`。

因此 prepare 命中 `NativeWALSuffix`，publish 命中 `NativeRangeWALSuffix`。
`EnableDeferredNativeWALJournal` 只把每个完整匹配 range 的 journal 与最终
Applied/DomainApplied 合并为一笔本地 bbolt 事务；native Apply/Sync、Raft
quorum、WAL stage、Lease/Fencing/CAS、RF3 与确认边界不变。

## 2. 新增测试

[whole_file_deferred_ranges_test.go](../fs/cluster/files/whole_file_deferred_ranges_test.go)
`TestFusedWholeFileDeferredMergesProductionRanges`：

- 使用真实三 voter Authority、三棵 RF3 `backend.Local`、真实
  `Store.PublishBatchWithProof` 与 fused release 回调；
- 登记与产品完全相同的三条 native/WAL 规则；
- 先写一个 warmup 文件吸收 volume/plan 首次分配，再测量第二个唯一内容文件；
- 通过测试 HTTP hook 分别在两个 RPC 边界读取 leader `authority.db` 的 bbolt
  meta TxID；
- 从恢复镜像读取本文件新增的 Authority journal 条目，断言域顺序；
- 逐字节读回两个文件，并断言 leader cut 稳定（`Pending=false`、
  `Last=Committed=Applied`）。

实测（同宿主，`CGO_ENABLED=0`，`-count=2` 两轮一致）：

```text
baseline: prepare 2 Authority tx, publish 2 Authority tx, total 4
deferred: prepare 1 Authority tx, publish 1 Authority tx, total 2
journal:  seq 12 namespace, 13 writer-lease,
          seq 14 placement, 15 namespace, 16 writer-lease
```

`-count=2` PASS 2.331s；focused race PASS 2.858s。测试只新增测试文件，未改
生产代码、Sync、RF3、Lease/Fencing、CAS、卷或 wire 格式。

## 3. 对写路径 P1 的含义

- O1 不是“没覆盖当前 lane”；真实 fused 请求上本地 Authority 事务从 4 降到 2。
- 既有同 ELF 10k c8 A/B 仍只有约 1.17% wall 中位改善，说明**本地 bbolt 事务
  数量不是当前 wall 上限**；Raft quorum 往返、leader fsync 的串行化或
  RF3 Data 等待仍需 block/off-CPU 归因。
- 因此下一步不是继续减少 Authority 事务或关闭 Sync，而是在产品 10k c8
  上采集 leader/Data block/off-CPU、RPC 往返与 Data `File.Sync` 等待，
  再对最大等待项做一个保留确认边界的改动。
- 共享内容（placement record 复用、publish 只有 `namespace, writer-lease`）
  的发布形态未纳入本测试断言；它不是本基准的唯一内容稳态，但应在后续
  dedup/共享内容矩阵单独覆盖，不能从本结果推断。

## 4. 不宣称

同宿主进程内 fixture、单进程三 voter、无跨机网络、无物理掉电、无 24h；
不构成产品三进程、正式性能、容量或跨机资格。

