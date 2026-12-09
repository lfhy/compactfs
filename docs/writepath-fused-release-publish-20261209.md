# 写路径：publish range 融合 relocatable release（2026-12-09）

## 目标与边界

新文件 create-with-lease 的 release 原本是独立 Authority proposal。上一提交已有
writerlease v3 `RelocatableReleasePayload`、`RegisterNativeRangeWALSuffix` 和全员
capability 门禁。本提交把三者接到产品路径：

- 同一个 `placement→namespace` publish range 末尾追加 exact writerlease v3 release；
- 只有 `Authority.RelocatableReleaseReady` 为真时才融合，否则完全保持旧的双提案与
  异步 cleanup 路径；
- 融合成功后本地 lease 直接删除并归还 cleanup permit，不再排队第二次 release；
- namespace 冲突/planning 失败发生在提案前；range 未提交则 release 不生效。

没有关闭 Sync、改变 RF3、Lease/Fence/CAS、admission 或卷格式。

## 实现

### Files

`fs/cluster/files/server.go` 新增可选：

```go
FusedRelease func(context.Context, writerlease.Record) ([]byte, bool)
```

`publishCommitCombinedMode`（单文件 direct/whole-file close）和
`publishCommitCombinedBatch`（K 文件 batch close）在构建
`BatchDependency.Commands` 时，把 namespace 命令后连续的 writerlease v3 payload
一并提交。最终 range 形状：

```
placement × K, namespace × 1, writerlease × K
```

`RegisterNativeRangeWALSuffix` 的 native pattern 是 `placement→namespace`，因此
一次 Authority completion 同时持久化 placement、namespace 与 K 个 release。

`dropLeaseCommitted` 只释放本地 prepared object、删除 lease、归还
`cleanupSlots` permit，不再调用 `Leases.Release`。未融合路径仍走
`dropLease` 原异步 worker。若 range 返回错误，包括 indeterminate，调用方仍走旧
cleanup；重复 v1 release 只会得到 `ErrStale`（cleanup 忽略错误），不会误删其他
token。

### cmd/server

- `meta_raft.go`：weighted 时同时注册
  `RegisterNativeRange(placement, namespace)` 和
  `RegisterNativeRangeWALSuffix([placement,namespace], writerlease.Domain)`。
  两者共享逐项相等的 native 前缀，native-only publish 仍走原两域 range。
- `namespaces.go`：weighted scope 注入 `FusedRelease`；先调用
  `RelocatableReleaseReady`（全员 capability barrier），再编码 exact v3 payload。
  HashiCorp/未激活/follower 返回 false，保持旧路径。

## 测试

`fs/cluster/files/relocatable_release_publish_test.go` 使用真实三 voter
Authority + 三 RF3 Local Data fixture：

- 单文件 whole-file close：create/final 两个 range；final payloads=3
  （placement+namespace+writerlease）；`DomainApplied[writerlease] == final.last`；
  active/local leases 为空；cleanup permit 为0；64 KiB 读回。
- 三文件 batch close：final payloads=7（3 placement + 1 namespace + 3 release），
  三个 `durable_closed`，全部读回。
- `FusedRelease=false`：final payloads=2，writerlease domain 不推进到 final tail，
  仍能 durable close 并读回。

`fs/cluster/writerlease` 新增 `TestStageBatchAppliesRelocatableReleases`：真实
`stageBatchApply` 同时应用两个 v3 事件，epoch/fence 不变、applied 推进、lease 清空。

`cmd/server` 更新并重跑
`TestMetaRaftNativeRangeWiringScalarWholeFileFusedRelease`：真实产品
`MetaServer.Run`（单 voter、三 Data）journal 形状为
`namespace, writerlease, placement, placement, namespace, writerlease`；
`createPairs=2`（create 前缀 + final 融合），final range 携带 v3 release，
Authority Tx delta 与 mixed 公式一致，64 KiB 后端读回。仍是一进程 fixture，
不是三进程/跨机。

## 未完成

- 真实 8/32 writer `proposals/file`、`entries/file`、`meta-syncs/file` 与吞吐 A/B
  尚未在本提交运行；未实测前不声明性能收益。
- namespace 冲突与 range committed 后 SIGKILL 的 Files 级崩溃重放仍需要真实进程
  证据；Authority 内核已有 committed/Pending 前缀测试。
- 成员二进制降级需 leader term 变化（见 capability gate 记录）；生产升级/回滚规程
  仍需固化。
- 跨机、物理掉电、24h retention、正式性能资格保持 OPEN。

## 同宿主 8/32 writer A/B（实现后补测）

测试入口：`BenchmarkDirectWholeFileConcurrentWriteLanes`，同一 commit、同一
`CPFS_WHOLEFILE_BENCH_ROOT`（disk4 隔离目录
`/srv/compactfs-xfs/disk4/mw-fused-ab-UCIMT9`），真实三 voter Authority + 三棵
`backend.Local` Data 树，`-benchtime=64x -count=2`。两侧都启用
`CPFS_WHOLEFILE_BENCH_PRODUCT_RANGE=1`（`placement→namespace` native range）；
fused 侧再加 `CPFS_WHOLEFILE_BENCH_FUSED_RELEASE=1`，只改变最终 range 是否携带
exact v3 release 及是否走 `dropLeaseCommitted`。该环境变量只存在于测试 fixture，
不改变产品默认。

| writers | fused | files/s（两次） | proposals/file | entries/file | meta-commits/file | meta-syncs/file |
|---|---|---|---|---|---|---|
| 8 | off | 105.9 / 109.3 | 2.271 / 2.279 | 4.271 / 4.279 | 2.000 | 3.000 |
| 8 | on | 107.3 / 111.4 | 2.006 / 2.006 | 5.006 / 5.006 | 2.000 | 3.000 |
| 32 | off | 107.9 / 112.0 | 2.273 / 2.272 | 4.273 / 4.272 | 2.000 | 3.000 |
| 32 | on | 112.8 / 115.0 | 2.007 / 2.007 | 5.007 / 5.007 | 2.000 | 3.000 |

观察：

- `proposals/file` 从约 2.27 降到约 2.01，证明 release 不再单独占 proposal；
- 但 `entries/file` 从约 4.27 升到约 5.01：cleanup coalescing 原本会跨 create
  合并异步 release，融合后每文件固定一条 exact v3 entry。总命令数没有下降，
  因此吞吐只在噪声范围内（8 writer +1.3~1.9%，32 writer +2.7~4.5%），
  `meta-commits`/`meta-syncs` 完全不变。本结果不支持“融合必然提升吞吐”的结论；
  它证明的是 proposal/fence 边界收敛，且没有破坏确认路径。
- 仍是同宿主 loopback fixture，不是跨机、掉电、24h 或正式性能资格。

## 未完成（补充）

- 8/32 A/B 只在 fixture 中完成；产品多进程 `benchmark-multiwriter.py` 的
  direct profile 尚未对 fused/off 做绑定当前 HEAD 的独立 A/B。
- entries/file 上升需要后续评估：若要同时降低 command 数，必须证明
  create+lease 或 prepare+final 的跨 domain 单事务 committed/Pending 前缀，
  不能把本次 proposal 下降当成净收益。

