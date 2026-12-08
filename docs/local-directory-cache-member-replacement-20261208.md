# Local 目录缓存对成员替换的自愈（2026-12-08）

## 症状

`Local` 用 `directories sync.Map` 缓存“祖先链已完成 `SyncDir`”的对象目录，
用来省掉重复 `MkdirAll`/目录 fsync（见 [hot path 记录](local-directory-sync-hotpath-20261126.md)）。
缓存记录的是**持久化完成**，不是目录当前是否存在。

真实成员替换（运维把成员目录清空/换盘，阵列进程不重启）之后：

```text
array members unavailable: acquire mutation lock: open owner directory:
  .../member-0/cpfs-array/v1/parts/<layout>/locks: no such file or directory
```

`objectDirectory` 命中缓存就直接返回，`os.Open`/`os.CreateTemp` 得到 ENOENT，
重建流程（`Repair` → 取 owner 锁 → 初始化成员）在第一步就永久失败。这不是
fail-closed 的安全问题，而是**替换后无法重建**的可用性缺陷。

## 修复

`fs/backend/local.go`

- 把建目录 + 逐级 `SyncDir` + 缓存写入拆成 `createObjectDirectory`，并新增
  `recreateObjectDirectory`（先 `directories.Delete` 再重建）。

`fs/backend/owner_linux.go`

- `AcquireOwner` 在 `os.Open(directory)` 得到 `os.ErrNotExist` 时丢弃缓存条目、
  重建目录并重试一次；仍失败才返回原错误。

`fs/backend/local.go: put`

- `os.CreateTemp` 得到 `os.ErrNotExist` 时同样丢弃缓存、重建、重试一次。

只对 ENOENT 做一次重试：其它错误（权限、IO、跨设备 link）保持原 fail-closed
语义。重建只创建目录与祖先同步，不写对象内容；父目录由 `MkdirAll` 重建后仍按
原逻辑逐级 `SyncDir` 后才重新缓存。没有放宽不可变发布、owner marker、条件写或
`ErrArrayLayout`/`ErrArrayUnavailable` 的错误分类。

## 新回归

- `fs/backend/local_directory_sync_test.go: TestLocalPutRecreatesRemovedCachedDirectory`
  —— 真实 Local：发布一个对象（建立缓存）→ `os.RemoveAll` 该对象目录 →
  再发布必须成功并可读回。
- `fs/backend/owner_linux_test.go: TestOwnerAcquireRecreatesRemovedCachedDirectory`
  —— Linux Local：acquire/release 后删除锁目录 → 再 acquire 必须成功并可 release。
- `fs/backend/array_test.go: TestArrayLocalReplacedMemberRebuildWindow`
  —— RAID5 + 4 个真实 Local 成员：写 seed → 清空 `member-0` 整棵树 → 写入必须
  `ErrArrayUnavailable` 且四个成员都没有 record → seed 仍可降级读 →
  `Repair(seed)` 成功重写 superblock → 同一写入成功且每个成员持有分片 →
  用同一组目录重新打开阵列可读回两个对象、`List` 恰好 2 项。

## 验证

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1            # ok 6.795s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run 'TestLocalPutRecreatesRemovedCachedDirectory|TestOwnerAcquireRecreatesRemovedCachedDirectory|TestArrayLocalReplacedMemberRebuildWindow' -count=1
```

## 边界

- 仍是同进程、真实本地文件系统的“成员被清空/换盘”模拟，不是物理热插拔、真实
  IO 错误、torn write 或掉电；也没有后台 rebuild/reshape。
- 重建仍要求所选 stripe 的全部成员可写；没有新增降级写。
- 跨进程/跨目录 owner 竞争、旧 Writer 互操作与 S3 成员不在本次范围。

