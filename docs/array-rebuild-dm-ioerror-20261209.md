# RAID/EC 真实 dm EIO × 重建期写入（2026-12-09）

`TestArrayRebuildDMIOErrorDuringWrite` 把替换成员放在真实 device-mapper +
ext4 的 128 MiB loop 镜像上。raid10 与 ec(k=4,m=2) 各 seed 18 个对象后移走
原成员目录并建立空替换目录，启动真实后台 `RunRebuild`；当替换成员出现
array superblock（重建已开始写）后，把 dm table 从 `linear` 切成 `error`。
内核实际返回 `EIO` 或 ext4 emergency read-only 的 `read-only file system`。

## 断言

- 重建以 persisted `failed` 结束，`Failed>0`，错误携带真实设备 IO 失败；
- 所有 18 个 seed 在整个故障窗口逐字节读回；
- 选中故障成员的并发写返回 `ErrArrayUnavailable` + 真实设备错误，且三个
  成员都没有该 key 的 record；
- 不选中该成员的写可以成功并读回；
- 操作员 `umount` → 恢复 `linear` → `e2fsck -f -y` → 重挂载后，用同一
  rebuild state 目录 resume，`Failed=0`、`PendingRepairs` 为空、状态
  `complete`；
- 收敛后写入新对象并读回，18 个 seed 再次全部读回。

## 命令与结果

```bash
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/<isolated> \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRebuildDMIOErrorDuringWrite$' -count=3 -timeout 20m
```

`-count=3` PASS：1.03s / 1.06s / 0.95s；完整 `fs/backend` PASS 13.693s。
工具确认无残留 `cpfsio` dm 设备或 loop。证据根保留在
`/srv/compactfs-xfs/disk4/array-rebuild-dmio-20261209`。

## 边界

仍是同宿主真实块设备错误，不是物理热插拔、撕裂写、跨机或掉电；24h
retention 与正式性能仍 OPEN。

