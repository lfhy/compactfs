# RAID/EC 真实 Local 重建窗口持续写与跨键伪 `ErrArrayBusy` 修复（2026-12-08）

## 范围（scope）

新增 `TestArrayRealLocalWritesDuringRebuild`
（`fs/backend/array_rebuild_write_window_test.go`），覆盖
`raid1/5/6/10/50/60/ec`。每个成员都是真实 `backend.Local` 目录；替换成员 0 的
整棵树后启动真实后台 `RunRebuild`。测试等待某次已完成 repair 初始化替换成员的
superblock，然后暂停在后续 repair step，同时启动 4 个 writer 写 12 个新键
（6 个选中替换成员、6 个不选中），让写入与剩余重建工作真正重叠。

## 发现并修复的缺陷

`Array.beginMutation` 用一个 256 槽的进程内 stripe 做短期互斥。可写 `Put`
以“非阻塞”方式获取该 stripe；一旦哈希碰撞，**无关对象**也会返回
`ErrArrayBusy`。后台重建会把多个 repair 与该批新写放在同一进程，实际触发：

```text
chunks/concurrent-0009: array object mutation is busy:
logical object "chunks/concurrent-0009" is already being modified
```

这不是同一对象的并发修改，而是 stripe 碰撞。修复保持原有语义边界：

- 若精确对象的持久 owner marker 已存在，仍立即返回 `ErrArrayBusy`；
- 只有在精确 marker 不存在（说明 stripe 被无关键占用）时才等待 stripe；
- 跨进程同对象争用仍由 `AcquireOwner` 返回 `ErrArrayBusy`，没有 TTL、抢锁或
  放宽 owner 语义；
- 卷格式、record 格式、superblock、确认边界均未改变。

## 实测

```bash
CGO_ENABLED=0 GOWORK=off TMPDIR=/srv/compactfs-xfs/disk4/mw-verify-20261208 \
go test ./fs/backend -run '^TestArrayRealLocalWritesDuringRebuild$' \
  -count=5 -v -timeout 300s
```

`-count=5` 全部 PASS，整组 4.41s；单轮 0.86–0.95s，各布局 0.09–0.17s。
修复前同一测试在 `raid50` 上出现上述伪 busy，`raid10/raid50/raid60` 还会在
替换成员尚未初始化时出现预期外的 `backend object not found`。

其他验证：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1      PASS 9.051s
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^(TestArrayRealLocalWritesDuringRebuild|TestArrayMutationLockExcludesAnotherProcess|TestArrayConcurrentRepairDeleteDoesNotResurrect)$' \
                                                              PASS 4.834s
```

测试同时断言：重建完成且 `Failed=0`；替换成员 superblock 存在；12 个 seed 与
12 个并发写入全部逐字节读回；用同一组 Local 重新打开阵列后仍全部读回。

## 边界

- 同宿主、真实 Local 目录的成员替换与在线重建，不是物理热插拔、真实设备
  EIO、torn write 或掉电证据。
- 测试为等待替换成员初始化而使用注入 step hook；它是测试窗口，不是产品
  可用性承诺。
- 降级写仍默认拒绝；replacement 初始化前的选中写入仍 fail-closed。跨机、
  掉电、正式性能仍 OPEN。

