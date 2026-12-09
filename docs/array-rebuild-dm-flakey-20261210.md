# RAID/EC 重建期真实内核间歇 EIO（dm-flakey，2026-12-10）

`TestArrayRebuildDMFlakeyMemberFailsClosedAndResumes` 把替换成员放在真实
device-mapper + ext4 的 128 MiB loop 镜像上。raid10（6 成员）与
ec(k=4,m=2) 各 seed 12 个对象后移走原成员目录并建立空替换目录，启动真实后台
`RunRebuild`，在重建停在第 4 个对象时把 member-0 的 table 从 `linear` 换成
`flakey`：1 秒健康窗口、1 秒内核返回 EIO 的故障窗口交替，不是应用层注入。

测试必须先用 `O_DIRECT` 直接读块设备观察到真实 EIO 才允许重建继续，避免 ext4
page cache 在故障窗口内返回缓存页而掩盖故障；随后清掉成员目录的 clean
page cache，让所有读写真正穿过 flakey table。

## 断言

- 重建在间歇 EIO 中以 persisted `failed` 结束：`Failed>0`、cursor 非空、
  `Processed>0`，错误携带真实 `EIO` 或 ext4 emergency read-only；
- 故障窗口内选中故障成员的写要么成功并逐字节读回，要么以
  `ErrArrayUnavailable` + 真实内核错误 fail closed；从未成功过的 key
  在全部成员上都没有 record；
- 种子对象与不选该成员的写在整个故障窗口逐字节读回；
- 操作员 `umount` → 恢复 `linear` → `e2fsck -f -y` → 重挂载后，用同一
  rebuild state 目录 resume，状态 `complete`、`Failed=0`、
  `PendingRepairs` 为空、`Processed==Total`；
- 收敛后所有可见 key 读回一致，分片 SHA 校验通过，全副本 commit record
  字节一致；失败且从未成功的 key 仍为 not-found；
- 以新的 `NewArray` 冷打开后全部对象再次读回。

## 命令与结果

```bash
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/array-flakey-6a6d8cc2 \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRebuildDMFlakeyMemberFailsClosedAndResumes$' \
  -count=3 -timeout 10m
```

`-count=3` PASS 8.683s（每个子运行都重新创建并清理独立的 loop/dm/ext4
成员）。focused race：

```bash
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/array-flakey-6a6d8cc2 \
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^TestArrayRebuildDMFlakeyMemberFailsClosedAndResumes$' \
  -count=1 -timeout 10m
```

PASS 4.267s；完整 `CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1`
PASS 14.902s。证据根保留在
`/srv/compactfs-xfs/disk4/array-flakey-6a6d8cc2`（测试清理 loop/dm 设备，
保留成员镜像与 rebuild sidecar）。

实现过程中修正了测试自身的问题：初次 seed 过大导致 loop ext4 空间不足；
`dm-flakey` 窗口单位是秒而不是毫秒；普通块设备读会命中 page cache，必须
`O_DIRECT` + mmap 对齐缓冲才能观察到真实 EIO。

## 边界

这是同宿主 Linux loop/dm 内核故障注入，不是物理热插拔、撕裂写、控制器缓存
掉电、跨机或物理掉电证据；也不覆盖 2–4h 持续写、生产 24h 与正式性能。
测试只新增测试代码，没有改动生产、wire、卷格式、Sync、RF3、Lease/Fencing
或 CAS。

