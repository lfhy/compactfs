# 写路径：Direct commit 复用快照镜像做版本校验（2026-12-08）

基线 `a3c89d19`，改动只涉及 `fs/core` 的 external 版本比较路径。
`CGO_ENABLED=0 GOWORK=off`；数据只落 disk4 隔离目录。

## 问题

一次 direct 写至少算三次 `ExternalVersion`：`ExternalSnapshotForDirect*` 一次、
`commitExternal` 的事务外预检一次、`Modify` 回调内的权威校验一次。每次都把整个
entry 编成 canonical JSON 再 SHA-256；分配画像里 `core.ExternalVersion` 的
`alloc_space` cum 占 26.96%，且成本随 chunk 数增长。

其中事务外预检和事务内校验在无并发写入时比较的是**同一个 entry 的同一个版本**。

## 改动

- `Namespace.Get` 本来就返回 `cloneEntry` 深拷贝，所以 direct 快照持有的 entry
  镜像可以直接复用，不需要额外拷贝（`fs/core/file.go` 的
  `directSnapshotEntry`）。
- 校验时先比较“当前 entry 是否与产生该版本串的镜像结构相等”：相等则版本必然相等
  （`ExternalVersion` 是 entry 的纯函数），跳过重新编码；任何差异（包括
  `ExternalVersion` 故意忽略的 `Nlink`）都回落到原来的 canonical hash。
  接受集合不变，只是去掉了可证明的重复计算。
- 覆盖两条路径：`commitExternal`（scalar/fallback direct commit）和
  prepared 路径（单文件 `PreparedExternalCommit` 与批量
  `externalDirectBatchEntry`，包括 `BindWindow` 的事务内校验）。
- 生命周期：镜像在消费证明时从 `*File` 上清除并移交给在途 plan，提交结束即释放，
  长生命周期 handle 不会为一个文件额外保留整条 chunk 列表。
- 窗口 CAS 不能复用版本镜像：`commitExternalWindow` 的谓词是“size + 指定 chunk
  未变”，不是整 inode 版本。新增 `versionMatch` 显式区分，只有整 inode 版本比较
  才走镜像快路径。（开发中先按 `direct` 判断，真实测试
  `TestDistinctWindowLeasesMergeWithoutLostUpdate` 立刻报
  `external file version conflict: input/output error`，修复后正常；这条回归保留。）

新增单测 `TestExternalWritePreservesBackendAndJournalPreimages/version-image`：
精确镜像被接受；`snapshotVersion` 为空时回落到 hash；仅 `Nlink` 差异回落到 hash
且仍接受；chunk、xattr、mtime 任一变化都被拒绝。

## 配对 A/B

旧 `a3c89d19` 与新源码各编译一个 `fs/cluster/files` 测试二进制，同一窗口交替
`old → new` 三轮，命令：

```text
<binary> -test.run '^$' -test.bench 'DirectFixedRawWriteMiss/bytes=4096$' \
         -test.benchtime=1s -test.count=1
```

| 轮次 | old | new | 配对差 |
|---|---|---|---|
| 1 | 2.565 ms/op | 2.383 ms/op | −7.09% |
| 2 | 2.568 ms/op | 2.350 ms/op | −8.49% |
| 3 | 2.585 ms/op | 2.316 ms/op | −10.43% |
| 中位 | 2.568 ms/op | 2.350 ms/op | −8.49% |

3/3 正向。分配同步下降：1,120,815–1,192,236 B/op → 936,185–966,289 B/op
（约 −18%），allocs/op 2,478–2,482 → 2,463–2,468。

### 磁盘 Data 变体（同窗口、同一对二进制）

```text
<binary> ... -test.bench 'DirectFixedRawWriteMissDisk$' -test.benchtime=1s
CPFS_DIRECT_DISK_ROOT=<disk4 isolated dir>
```

| 轮次 | old | new | 配对差 |
|---|---|---|---|
| 1 | 3.508 ms/op | 3.273 ms/op | −6.70% |
| 2 | 3.626 ms/op | 3.373 ms/op | −7.00% |
| 3 | 3.496 ms/op | 3.267 ms/op | −6.55% |
| 中位 | 3.508 ms/op | 3.273 ms/op | −6.70% |

3/3 正向；B/op 1.03–1.07 MB → 0.86–0.90 MB。落盘份额本身不随改动变化，所以相对
收益按分母变大而收窄到约 −6.7%，方向与量级都保留。

## 范围与边界

- 这个 micro 的 Data 副本是 `backend.NewMemory()`、RPC 走 loopback、元数据落本地
  bbolt，因此实测的是控制面；不含数据盘 fsync，不是耐久性结论。
- micro 往同一文件递增 offset 写，entry 的 chunk 数随 b.N 增长，所以绝对 ms/op
  不是稳态值；这里只主张同窗口配对差的方向与量级。
- 该 fixture 的元数据引擎是 bbolt，实测命中的是 scalar/fallback 通道。
  prepared/batch 通道要求元数据引擎实现 `meta.ReplicationPreparer`（bbolt/Pebble
  都不实现，生产用 `fs/replica.Engine`）；只装 batch committer 仍会在
  `PrepareBatch` 报 “metadata engine cannot prepare a replicated namespace
  modification”。因此 prepared/batch 走同一快路径但**尚无配对 A/B**（OPEN，
  前置是 replica-engine fixture，不是 committer）。
- 同宿主、单进程；不是跨机、掉电或正式性能资格。确认语义、RF3、Lease/Fencing、
  Sync 边界均未改动。
