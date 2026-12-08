# RAID/EC 真实 Local 成员目录替换（2026-12-08）

源码基线 `acf644e9`（产品代码未变，只新增测试）。数据落
`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/localarray-20261208` 隔离目录。

## 做了什么

之前的重建窗口门禁用的是内存成员（`TestArrayRebuildWindowRejectsWrites…`），
Local 只有一条 RAID5 的“整棵成员树被删”回归。新增
`TestArrayLocalMemberDirectoryReplacement`，把同一门禁搬到**真实 Local 成员目录**，
并且替换方式是操作员式换盘：

1. 先写入一个必然选中 0 号成员的 seed 对象，确认 0 号成员持有 superblock；
2. `os.Rename` 把整棵已填充的成员树移到 `<dir>.replaced` 保留，原路径新建空目录；
3. 校验新目录下 superblock 为 `ErrNotFound`（确实换掉了）；
4. 选中该成员的写入必须 `ErrArrayUnavailable`，且**任何**成员都不得出现该 key 的
   record；
5. online 窗口：不选中该成员的 stripe 继续写并读回；已存在对象降级读通过；
6. 前台 `Repair` 重建 superblock 与分片后，同一写入成功，选中成员逐个持有分片；
7. 保留的旧树重新打开后仍持有原 superblock（证明换下来的不是空壳）；
8. 用同一组目录重新 `NewArray`，seed 与重建后写入都可读回。

覆盖 raid1/5/6/10/50/60/ec（raid0 排除：单成员丢失不可恢复），每个布局跑
**online** 与 **quiesced** 两个窗口。quiesced 表示替换期间没有并发写，替换后先
`Repair` 再恢复写入。

## 实测

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/localarray-20261208 \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend/ \
  -run TestArrayLocalMemberDirectoryReplacement -count=1 -v
--- PASS: TestArrayLocalMemberDirectoryReplacement (0.35s)
ok  github.com/lfhy/compactfs/fs/backend  0.360s
```

14 个子测试（7 布局 × 2 窗口）全部 PASS。

顺带验证了一个真实副作用：换树后成员对象目录不再存在，`Repair` 写入会命中
`5574fb4c` 修好的 ENOENT 自愈路径（丢缓存、重建目录、重试一次），而不是永久失败。

## 边界（不得外推）

- 同进程、真实本地文件系统、前台 `Repair`；不是物理热插拔、真实 IO 错误、
  torn write、后台 rebuild/reshape 或降级写。
- 没有定义“重建期间允许降级写并降低保护等级”的语义；当前实现是选中缺失成员的写
  直接 fail closed，这条不变。
- 不是跨机、掉电或正式性能证据。
