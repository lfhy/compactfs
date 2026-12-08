# Array member real device IO error：fail closed、降级读与恢复（2026-12-08）

## 范围（scope）

新增 opt-in 测试
`TestArrayMemberDeviceIOErrorFailsClosedAndRecovers`
（`fs/backend/array_dm_ioerror_linux_test.go`，Linux only）。它把阵列的一个成员
放在真实 ext4 文件系统上，该文件系统由 device-mapper 设备提供；初始化时使用
`linear` 表，随后在挂载状态下把同一设备表替换为 `dm-error`，使内核只对该成员
返回真实 EIO/EROFS，其他成员仍是普通 `/srv/compactfs-xfs/disk4` 目录。

覆盖 `raid1/5/6/10/50/60/ec`；raid0 排除（单成员丢失不可恢复）。

## 实测

环境：同宿主 Linux，root；`dmsetup` 有 `linear/error/flakey` target；测试根为
`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/array-dm-evidence-20261208`，
每次运行在独立 `array-dm-ioerror-<level>-*` 目录内创建 128 MiB 镜像、loop
设备、dm 设备与挂载；结束后卸载并移除 dm/loop，工作区无残留挂载或设备。

命令：

```bash
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/array-dm-evidence-20261208 \
CGO_ENABLED=0 GOWORK=off \
go test ./fs/backend -run 'TestArrayMemberDeviceIOErrorFailsClosedAndRecovers' -count=1 -v -timeout 15m
```

结果：整组 2.15s，7/7 子测试 PASS：

```text
raid1 0.35s  raid5 0.28s  raid6 0.30s  raid10 0.29s
raid50 0.28s raid60 0.33s ec 0.31s
```

每个子测试的实际内核拒绝（测试日志原文，路径省略）：

```text
raid1 : acquire mutation lock: create object temporary file: .../locks/.compactfs-put-*: input/output error
raid5 : upload parts: member m0: create object directory: mkdir .../parts/<key>/<part>: input/output error
raid6 : acquire mutation lock: create object temporary file: ...: input/output error
raid10: acquire mutation lock: create object temporary file: ...: input/output error
raid50: upload parts: member m0: create object directory: mkdir ...: input/output error
raid60: upload parts: member m0: create object directory: mkdir ...: input/output error
ec    : upload parts: member m0: create object directory: mkdir ...: input/output error
```

失败写入均返回 `ErrArrayUnavailable`，全部成员都没有发布该对象的 commit
record。故障窗口内，已存在的 seed 对象仍可降级读回；不选中故障成员的条带
继续写入并读回。恢复时先卸载文件系统，把 dm 表换回 `linear`，`e2fsck -f -y`
修复内核因 IO 错误标记的 emergency read-only 状态，再重新挂载；随后
`Repair(seed)`、同一写入成功、逐成员验分片，并以同一组 Local 重新打开阵列
读回 seed 与新对象。

## 边界

- 这是**同宿主真实块设备 IO 错误**证据，不是物理热插拔、物理盘故障、torn
  write、后台 rebuild/reshape、降级写或掉电证据。
- 内核错误发生在成员的**首次写侧访问**（per-object mutation lock 临时文件，
  或 part 上传目录创建），在正文分片/commit record 发布之前。测试因此证明
  “设备 EIO → 写入 fail closed 且无 record”，但尚未证明“部分分片已上传后
  的后续设备错误会回滚该 stripe”；该窗口仍 OPEN。
- `e2fsck` 是操作员恢复步骤的一部分，不是自动恢复；恢复后的可用性不表示
  生产环境可忽略 IO 错误。
- 跨物理机、控制器/线缆故障、真实多盘重建与正式性能仍 OPEN。

## 复现清理

测试使用 `t.Cleanup` 依次 umount、`dmsetup remove -f`、`losetup -d`；运行后
`mount | grep array-dm-ioerror`、`losetup -a`、`dmsetup ls` 均无残留。镜像与
证据目录保留在隔离测试根下，未写入 `/data1`。

