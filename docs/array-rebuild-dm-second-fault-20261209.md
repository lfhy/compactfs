# RAID/EC 重建期第二个真实 dm 成员 EIO（2026-12-09）

## 结论

`TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes` 在 raid10 与
ec(k=4,m=2) 上各使用两个独立 loop + device-mapper + ext4 成员，复现
“替换成员已在真实重建、随后第二个成员也返回 EIO”的组合：

- 成员 0 是空替换目录，`RunRebuild` 已写入若干对象并初始化 superblock；
  暂停窗口内并发提交 6 个新对象，然后把成员 0 的 dm table 从 `linear`
  切成 `error`；
- 首次失败持久化为 `failed/Failed=1`，`cursor=chunks/dm2-seed-002`、
  `processed=3/18`，非空且小于 `Total`；`ReadRebuildStatus` 读回同一 cut；
- 随后把成员 1 也切成 `error`，并用直接块设备读确认两个 mapper 都返回
  `EIO`；sidecar 的 `state/cursor/processed` 不变；
- 两次故障期间：raid10 选中 `[0,1]` 整对镜像的读返回
  `ErrArrayUnavailable`，其余 raid10 key 与全部 EC key 逐字节读回；
  raid10 `[0,1]` 写返回 `ErrArrayUnavailable`+真实 EIO/RO 且所有成员
  无 record，`[4,5]` 的并发写成功并读回；EC 每个 key 都选中全部成员，
  所有写 fail closed；
- 两个成员仍 EIO 时再次 `RunRebuild` 不得完成；修复前它会因 inventory
  丢失整组 key 而把 `Total` 从 24 缩到 17 并错误发布 `complete`。本次
  一并修复：`rebuildInventory` 现在要求每个 stripe group 至少有一个
  `checkMember` 可枚举成员，否则 inventory fail closed，并持久化
  `failed/Failed=1/LastError`，保留上一轮 `Total/Processed` 与 cursor；
- `umount → linear → e2fsck -f -y → remount` 恢复两个成员后，用同一
  sidecar 续跑至 `complete/Failed=0`、`processed=total`（raid10 28/28、
  EC 24/24），seed、暂停窗口写和独立写全部逐字节读回；所有选中成员的
  commit record 逐字节一致，`verifyArrayRebuildParts` 通过，重开阵列
  仍一致；失败写没有留下 record。

这不是重复单成员 dm EIO：两个成员同时通过真实内核块设备路径失败，且
第二个故障发生在首个失败已持久化之后。仍是同宿主 loop+dm 内核 EIO，不是
物理热插拔、短写/撕裂写、掉电、跨机或正式性能。

## 产品修复

`fs/backend/array_rebuild.go`：

1. `rebuildInventory` 增加按 `a.width` 划分的 stripe-group 覆盖检查。
   空替换成员的 `checkMember` 失败可以跳过（同组其他成员仍可枚举），
   但整个 group 没有可枚举成员时返回 `ErrArrayUnavailable`，不再静默
   缩小扫描集；
2. inventory 失败路径把 `failed/Failed=1/LastError` 写入 sidecar，并保留
   前一状态的 `Total/Processed/Cursor`，使下一次运行仍从同一 cut 续跑。

确定性回归 `TestArrayRebuildFailsClosedWhenStripeGroupHasNoEnumerableMember`
使用真实 `backend.Local` 语义的 fault backend：成员 0 为空替换、成员 1
不可读时首轮必须 `failed`，恢复成员 1 后同一 state 目录完成并读回全部
对象。

## 测试

```bash
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/array-rebuild-dm2-XdGIFv \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes$' -count=3 -timeout 20m -v
```

`-count=3` PASS 4.881s；三轮分别 1.61/1.63/1.64s，每轮 raid10 0.73–0.74s、
ec 0.87–0.89s。单轮 `-count=1` PASS 2.343s。关键日志：

```text
raid10 first real EIO cut: state=failed cursor="chunks/dm2-seed-002" processed=3/18 failed=1
raid10 second-fault rebuild attempt: state=failed cursor="chunks/dm2-seed-002" processed=3/18 failed=1
       err=array rebuild inventory: array members unavailable: array stripe group 0 has no enumerable member
raid10 resumed same sidecar: state=complete processed=28/28 repaired=21
ec     second-fault rebuild attempt: state=failed cursor="chunks/dm2-seed-002" processed=3/24 failed=1
       err=... read .../member-1/.../objects/...: input/output error
ec     resumed same sidecar: state=complete processed=24/24 repaired=21
```

Race：

```text
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/array-rebuild-dm2-race-9iq7xM \
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^(TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes|TestArrayRebuildFailsClosedWhenStripeGroupHasNoEnumerableMember)$' \
  -count=1 -timeout 20m
PASS 3.146s (dm 2.03s: raid10 0.86s, ec 1.16s; inventory regression 0.09s)
```

包级与全仓（同一提交）：

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1        PASS 15.175s
CGO_ENABLED=0 GOWORK=off go test ./...                        PASS (authority 146.013s, files 132.072s, backend 17.896s)
CGO_ENABLED=0 GOWORK=off go vet ./...                         PASS 3.74s
CGO_ENABLED=0 GOWORK=off go build -trimpath -o /tmp/compactfs-raidec-online2 . PASS 7.74s
```

证据根保留在 `/srv/compactfs-xfs/disk4/array-rebuild-dm2-XdGIFv`（`-count=3`）
与 `/srv/compactfs-xfs/disk4/array-rebuild-dm2-race-9iq7xM`（race）。
`losetup -a` / `dmsetup ls` 在测试后仅显示测试前已存在的 `/dev/loop0` 与
`cpfsfl3154725`，无新增 mapper/loop/mount 残留。

## 边界

- 仅同宿主 loop+dm `linear→error` 内核 EIO；不是物理热插拔、控制器/盘缓存
  掉电、短写、撕裂写或跨机；
- 覆盖 raid10 与 ec(k4,m2)，未把 raid50/60 的第二个成员组合纳入本轮；
- 未修改 CPFSAO01、superblock、part/record 格式、Sync、RF3、Lease/Fencing
  或写确认边界；
- 24h retention、正式性能、真实多进程产品路径仍 OPEN。

