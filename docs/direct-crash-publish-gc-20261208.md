# direct/session publish-before-commit 崩溃 + 替换服务实例 + 物理 GC（2026-12-08）

## 范围（scope）

新增 Linux 测试
`TestDirectPublishBeforeCommitCrashThenGCSweepsOrphans`
（`fs/cluster/files/direct_crash_orphan_gc_test.go`）。它把三个此前分开的机制
组合进同一条真实进程生命周期：

1. 子进程使用真实 `Store`、真实 placement `index.db`、真实 `meta.db` 和三个
   真实 `backend.Local` Data 成员；
2. 写入并提交 baseline，然后 `direct.begin` → RF3 上传 → `direct.publish`，
   **不提交 namespace mapping**；
3. 子进程把 lease/session/handle、orphan key、descriptor ObjectID、baseline
   字节写入并 fsync witness，然后 `SIGKILL` 自己；
4. 父进程在完全相同的 durable 目录上打开**替换服务实例**（新的 Authority
   epoch、新的 in-memory handle/lease registry）；
5. 断言 committed baseline 仍可读、旧 lease 返回 `ESTALE`；
6. 等 placement `PrepareTTL=50ms` 和 Data `ProtectionTTL=50ms` 过期后，执行
   真实 `Store.GC`（`Grace=300ms`）：
   - `RemovedPlacements=1`
   - `Deleted=3`
   - `Bytes=3 × 8192`
7. 逐成员删除检查：orphan object、descriptor 均为 `backend.ErrNotFound`；
   committed baseline 的 object/descriptor 仍在；baseline 再次读回一致。

## 实测

```text
PASS 0.51s / 0.50s（-count=2）
focused race PASS 1.608s
```

没有修改生产数据路径、GC 策略、TTL 默认值或卷格式；新增的唯一生产代码是测试
fixture 的 `newDirectFixtureWithDataAtRoot`，它让 placement/meta 使用稳定目录，
普通 fixture 仍使用临时目录。

## 边界

- 这是**同宿主 Files + Data 子进程 crash + 替换服务实例**。替换实例的
  Authority 是新的内存实例，不等同于真实三 Meta Raft 的 leader 选举；真实
  serving leader SIGKILL/换主证据在 `hashicorp-serving-leader-kill-20261208.md`。
- TTL 被压到毫秒级，仅用于测试；生产 24 小时保留期演练仍未做。
- 物理副本是真实 Local 目录，但不是跨物理机、掉电或 torn write。
- 该组合证明 crash 后 durable orphan placement 与三份物理副本可由真实 GC
  清除，且 committed mapping 不误删；跨机、掉电、正式 24h retention 仍 OPEN。

