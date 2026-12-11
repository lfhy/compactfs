# Five-minute RAID/EC sustained writes under real dm-error（2026-12-11）

本记录把已提交的 `TestArrayRebuildDMErrorSustainedOnlineWrites` 推到其 harness
允许的最大窗口 `5m`，并在同宿主真实 loop+device-mapper+ext4 替换成员上完成。它不修改
生产写入路径、卷格式、Sync/RF3、Lease/Fencing 或 CAS 语义，也不是物理热插拔、掉电或
正式性能资格。

## 1. 运行身份

- 源码父提交：`dc506a60`；本记录与全部文档在其后单独提交。
- Linux kernel：`6.12.0-211.73.1.el10_2.x86_64`。
- 测试二进制：
  `/srv/compactfs-xfs/disk4/mw-array-sustained-5m-20261211.vL9Nna/backend.test`
- binary SHA-256：
  `9ce2bf76a240a5cdd707a5ee74c29c755935d628b89f9d33c0f5d1b4ddfde3df`
- 日志：
  `/srv/compactfs-xfs/disk4/mw-array-sustained-5m-20261211.vL9Nna/go-test.log`
- 日志 SHA-256：
  `6ecd14d7af120f095e04e1b060a9398c6ddf4106f49f9f022205fd8ceb2c0f64`

实际命令：

```sh
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/mw-array-sustained-5m-20261211.vL9Nna \
CPFS_ARRAY_DM_SUSTAINED_WINDOW=5m \
/srv/compactfs-xfs/disk4/mw-array-sustained-5m-20261211.vL9Nna/backend.test \
  -test.run '^TestArrayRebuildDMErrorSustainedOnlineWrites$' \
  -test.v -test.timeout=20m
```

## 2. 真实故障与写窗口

每个布局都使用独立的真实 loop 镜像、device-mapper 成员和 ext4：

1. 启动 RAID10(6) 或 EC(k4,m2) 的后台重建。
2. 等替换成员 superblock 初始化后，在真实 `RunRebuild` 步骤内暂停。
3. 把替换成员从 `linear` 切到内核 `error` target，并清理页缓存。
4. 四个 writer 持续写 selected 与 independent key 五分钟；每次成功立刻逐字节读回。
5. 每次失败必须是携带真实 EIO/只读拒绝的 `ErrArrayUnavailable`，不得留下可见记录。
6. 至少一次确定失败必须与仍存活的重建 goroutine 重叠。
7. 恢复 `linear`、`e2fsck`、重新挂载后，从同一 state directory 续跑至
   `complete/Failed=0/PendingRepairs=0/Processed==Total`。
8. 在恢复后的阵列和 fresh open 上读回 seed 与最新成功 payload，并确认 failed-only key
   仍不存在。

## 3. 结果

`PASS 602.15s`；RAID10 与 EC 子测试分别为 `301.25s`、`300.90s`，窗口均为 `5m0s`。

| 布局 | selected keys | independent keys | 成功 | 确定失败 | 重建存活期间失败 |
|---|---:|---:|---:|---:|---:|
| RAID10(6) | 6 | 6 | 275,380 | 360,915 | 5 |
| EC(k4,m2) | 6 | 0 | 0 | 472,596 | 9 |

RAID10 在故障期间继续写不选 replacement 的 independent key，并对每次成功做立即读回；
selected key 的真实拒绝与重建重叠。EC(k4,m2) 的每个对象都选中 replacement，因此窗口中
没有伪成功，全部写失败都经过真实内核 `error` target。两种布局完成后均无 dm mount、
loop device 或测试进程残留；证据目录保留两个 `member-0.img`、日志和测试二进制。

每个布局的累计尝试分别为 636,295 与 472,596 次，低于“每个独立矩阵最多
1,000,000 文件对象/操作记录”的硬上限；这里计数是测试操作尝试数，不是累计历史账本。

## 4. 证据边界

该记录证明同宿主 Linux 内核 `device-mapper` EIO 与真实后台重建、五分钟持续写、逐字节
读回、失败封闭和清障续跑的组合。它不证明：

- 物理热插拔、坏盘替换、控制器/盘缓存掉电或 torn write；
- 跨物理机、网络分区或真实运维平台；
- 2–4 小时稳态、24 小时保留或正式性能；
- `Put` 返回即数据已跨故障域持久化，或降级写入能力。

因此 RAID/EC 在线故障仍只有 scoped PASS；上述边界继续在验收总表和
`.agents/note/ISSUES.md` 中保持 OPEN。
