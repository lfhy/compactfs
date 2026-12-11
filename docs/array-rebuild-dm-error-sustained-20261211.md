# RAID/EC sustained online writes under a real dm-error rebuild fault（2026-12-11）

本记录绑定源代码父提交 `723fe636`（本测试与文档在其后单独提交）。这是同宿主
loop+device-mapper+ext4 内核故障测试，不修改生产写入路径、卷格式、Sync/RF3、
Lease/Fencing 或 CAS 语义。harness 允许的最大五分钟窗口另见
[five-minute exact-binary record](array-rebuild-dm-error-sustained-5m-20261211.md)。

## 测试目标

新增 `fs/backend/array_rebuild_dm_error_sustained_linux_test.go` 的
`TestArrayRebuildDMErrorSustainedOnlineWrites`，补齐既有“故障期间一次性并发写”门禁之外的
有界持续写窗口：

- RAID10（6 成员）与 EC(k=4,m=2) 都使用真实 loop 设备、device-mapper 和 ext4 替换成员。
- 替换成员完成 superblock 初始化后，在真实 `RunRebuild` 的第四步暂停，把设备表从
  `linear` 切换为内核 `error` target，并清理页缓存。
- 四个 worker 在 operator 声明的 `5s..5m` 窗口内持续覆盖选中替换成员的 key 和独立 key。
- 每次成功 `Put` 必须立即逐字节读回。
- 每次失败必须是 `ErrArrayUnavailable`，携带真实 EIO/只读拒绝，且不得发布可见记录。
- 至少一次确定失败必须发生在重建 goroutine 仍存活时。
- 重建必须持久化 `failed`；恢复 `linear`、`e2fsck`、重新挂载后，同一 state directory
  必须续跑到 `complete/Failed=0/PendingRepairs=0/Processed==Total`。
- 最后在故障恢复后的阵列和全新 `NewArray` 上读回 seed、最新成功 payload，并复核失败
  key 不存在。

## 最终 exact-binary 结果

测试二进制：

```text
/srv/compactfs-xfs/disk4/mw-array-sustained-final-56llqU/backend.test
sha256 9ce2bf76a240a5cdd707a5ee74c29c755935d628b89f9d33c0f5d1b4ddfde3df
```

运行命令：

```sh
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/mw-array-sustained-final-56llqU/data \
CPFS_ARRAY_DM_SUSTAINED_WINDOW=30s \
/srv/compactfs-xfs/disk4/mw-array-sustained-final-56llqU/backend.test \
  -test.run '^TestArrayRebuildDMErrorSustainedOnlineWrites$' \
  -test.count=1 -test.v
```

`PASS 61.01s`，两个子测试均为 30 秒持续写窗口：

| 布局 | 窗口 | selected keys | independent keys | 成功 | 确定失败 | 重建存活期间失败 |
|---|---:|---:|---:|---:|---:|---:|
| RAID10 | 30s | 6 | 6 | 27,232 | 35,573 | 4 |
| EC(k4,m2) | 30s | 6 | 0 | 0 | 46,322 | 9 |

RAID10 成功对象在故障期间立即读回，全部独立写和 seed 在恢复后读回；EC 在所有目标成员
均被真实 `error` target 拒绝时没有伪成功，恢复后完成重建并从同一 state directory 重开。
两个布局均持久化真实失败、拒绝错误记录，并在清障后收敛。

同一最终源码的 focused race：

```sh
CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/mw-array-sustained-0TFumE \
CPFS_ARRAY_DM_SUSTAINED_WINDOW=5s \
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^TestArrayRebuildDMErrorSustainedOnlineWrites$' -count=1 -v
```

`PASS 11.18s`；RAID10 记录 3,434 成功、4,363 失败、5 个重建存活期间失败；EC 记录
5,881 失败、12 个重建存活期间失败。

## 回归门禁

- focused exact-binary 30s：PASS 61.01s。
- focused race 5s：PASS 11.18s。
- `CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1`：PASS 17.856s。
- `CGO_ENABLED=0 GOWORK=off go test ./... -count=1`：PASS。
- `CGO_ENABLED=0 GOWORK=off go vet ./...`：PASS。
- `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`：PASS。

## 证据边界

该测试证明的是同宿主 Linux 内核 device-mapper `error` 故障、ext4 错误传播、真实重建和
有界持续写组合。它不证明物理热插拔、控制器或盘缓存掉电、短写/撕裂写、跨物理机、
24 小时连续运行或正式性能；也没有把有限窗口写成 2–4 小时稳态资格。证据目录保留在
`/srv/compactfs-xfs/disk4/mw-array-sustained-final-56llqU` 和
`/srv/compactfs-xfs/disk4/mw-array-sustained-0TFumE`。
