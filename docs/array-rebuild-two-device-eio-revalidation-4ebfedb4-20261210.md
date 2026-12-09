# RAID/EC 双设备在线 EIO fail-closed 与同 sidecar 恢复复验（2026-12-10）

## 结论与范围

在 clean `4ebfedb4` 上复跑
`fs/backend/TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes`，四个布局
raid10、raid50(6,group3)、raid60(8,group4)、ec(k4,m2) 全部通过：

```text
--- PASS: TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes (3.11s)
    --- PASS: .../raid10 (0.70s)
    --- PASS: .../raid50 (0.79s)
    --- PASS: .../raid60 (0.73s)
    --- PASS: .../ec    (0.89s)
```

这是**同宿主** loop + device-mapper + ext4 的真实内核 I/O 错误，不是
物理拔盘/热插拔、短写/撕裂写、盘或控制器缓存掉电，也不是跨机、24h 或
正式性能资格。

## 执行

```bash
mkdir -p /srv/compactfs-xfs/disk4/array-dm-eio-4ebfedb4b
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/array-dm-eio-4ebfedb4b \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes$' \
  -count=1 -v -timeout 30m
```

- 源码 HEAD：`4ebfedb4deeb4e442429d69baa268ec5a1c41e29`，工作树干净。
- 产品 ELF 不参与该包测试；本轮 `bin/compactfs` SHA-256 为
  `614395c38d266407f9e5fa6be8796c832590f8df9aec45675b33430c9b5f30bf`。
- 原始日志：`/srv/compactfs-xfs/disk4/array-dm-eio-4ebfedb4.log`
- 证据根：`/srv/compactfs-xfs/disk4/array-dm-eio-4ebfedb4b`

## 故障链

每个布局使用两个独立 loop+dm+ext4 成员，成员 0 是已开始重建的空替换：

1. 成员 0 切 `error`：sidecar 在首个真实 EIO 后持久化
   `state=failed`、`Failed=1`，保留失败 cut：
   - raid10 `cursor=chunks/dm2-seed-002`、`processed=3/18`
   - raid50 `cursor=chunks/dm2-seed-004`、`processed=5/18`
   - raid60 `cursor=chunks/dm2-seed-004`、`processed=5/18`
   - ec `cursor=chunks/dm2-seed-002`、`processed=3/18`
2. 成员 1 再切 `error`，sidecar 不推进。第二次重建尝试仍为 `failed`：
   - raid10：`stripe group 0 has no enumerable member`
   - raid50：成员 1 表现为 `read-only file system`（dm 错误后的只读挂载），
     重建在 `chunks/dm2-seed-005` 停止并保持 `failed`
   - raid60 / ec：成员 1 对象读取返回 `input/output error`，重建停止并保持
     `failed`
3. 双故障期间读路径 fail closed：失去整组的布局拒绝读取需要该组的对象；
   raid60 由两个 parity 分片重建读回；EC 从剩余四成员读回。写路径对失效组
   返回 `ErrArrayUnavailable` 且不写 record，完整组写入成功并读回。
4. 清除两个成员的故障后，同一个 sidecar 目录恢复并最终 `complete`：
   - raid10/raid50/raid60：`processed=28/28`，`repaired=21/19/19`
   - ec：`processed=24/24`，`repaired=21`
   - 所有 seed/window/独立写对象和 commit record 逐字节读回，重开一致。

`processed=9/28` 的中间 cut 出现在第二次故障期间，证明失败状态会保留
已经成功的前缀，而不是把 `Total` 缩小后错误发布 `complete`；这正是此前
`rebuildInventory` fail-open 修复要防止的行为。

## 仍然 OPEN

- 物理热插拔、拔盘、短写/撕裂写、控制器或盘缓存掉电。
- 跨物理机、24h 保留、正式性能资格。
- 物理故障下的自动重建编排与运维演练。

本记录不改变上述边界。
