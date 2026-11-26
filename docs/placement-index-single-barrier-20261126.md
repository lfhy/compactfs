# Placement 索引单屏障与实测边界（2026-11-26）

## 变更

`fs/cluster/placement` 的活动库、活动快照重开和身份 rebase 统一通过
`openPlacementIndex` 打开 bbolt：`NoSync: true`，由原有、唯一的
`Store.syncIndex`/`db.Sync()` 在 mutation 成功后提供持久屏障。

这不是“关闭持久化”：`apply` 成功返回前仍显式同步索引；初始化、活动快照发布和身份
rebase 也在发布前显式同步。改变的是不再让 bbolt 每次 `Update` 内部再执行数据页与
meta 页两次 `fdatasync`，然后再由业务层调用第三次 `Sync`。

## 真实 A/B

同一宿主、同 harness、同一配置、100 次 256 B
`CreateData + WriteAt + Sync(true) + Close`：

| 并发 | clean `de05922` | Placement 单屏障 | 变化 |
|---:|---:|---:|---:|
| 1 | 1.615789 s，P50 15,428 µs | 1.616 s，P50 15,428 µs | 无可辨识变化 |
| 8 | 1.266681 s，P50 88,125 µs | 1.316 s，P50 88,125 µs | 噪声/轻微回退，不宣称收益 |

- 基线报告：`/srv/compactfs-xfs/disk4/cpfs-perf-20261126-baseline.json`
- 基线二进制 SHA-256：`70937c53b21114b308c74df75975ced0d5f37e03fcab7009051bc352e754f1cd`
- 优化二进制：`/srv/compactfs-xfs/disk4/cpfs-perf-20261126-placement-nosync-bin`
- 优化二进制 SHA-256：`d58fa4e7727098107b03e2617b6cf1f73ea4991d62bb16fafdad4b70b0b025d8`
- 优化报告：`/srv/compactfs-xfs/disk4/cpfs-perf-20261126-placement-nosync.json`

结论是：该改动只消除 Placement 内部冗余同步，端到端没有可辨识收益，不能作为吞吐
资格。实际 leader `strace` 中 Placement 仅约 1.31 fsync/op，远低于 Authority 与
weighted Raft 各自约 21.8 fsync/op。

## 持久化与兼容

- 不改变索引 schema、卷格式、RF3 receipt、Authority quorum 或确认边界。
- 现有注入 `syncIndex` 失败的测试继续要求失败后路由/读写 fail closed。
- 新增检查活动快照重开与普通重启后仍使用单一显式同步路径，防止误把 bbolt 隐式
  同步重新打开。

## 测试

`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/placement -count=1` 通过；
`CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/placement -count=1` 通过。

