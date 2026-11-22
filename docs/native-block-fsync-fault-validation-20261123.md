# Native 元数据块层 fsync 故障验证

本文记录 Native 元数据引擎在真实块层故障下的可选 Linux 集成测试。测试不使用 mock，也不在生产代码增加故障 hook；它利用 `fs/meta.NativeEngine` 已有的包内 `syncDirectory` seam，在检查点 rename 完成后、目录 fsync 前与外部 runner 同步。

## 边界

首个目标是 [`NativeEngine.Compact`](../fs/meta/native.go) 的检查点发布顺序：

1. 写入并 `Sync` 临时 checkpoint；
2. rename 为 `native.wal`；
3. `fsync` 元数据目录；
4. 只有目录 fsync 成功后才替换引擎持有的文件描述符。

[`TestNativeCheckpointBlockFaultInjection`](../fs/meta/native_block_fsync_linux_test.go) 只在外部 runner 设置 `CPFS_NATIVE_BLOCK_FAULT_*` 环境变量时运行；普通测试直接 skip，不创建设备或挂载。外部 runner 为 [`verify-native-block-fsync.py`](../scripts/verify-native-block-fsync.py)，支持两个严格限定的场景：

- `fsync-error`：dm-flakey `error_writes` 让上述目录 fsync 收到真实 `EIO`，验证 Compact/Close 错误传播、引擎 poison，以及显式卸载和自有块栈重建后的冷重开。
- `drop-writes-crash-reset`：dm-flakey `drop_writes` 在故障窗口接受写并返回成功；runner 对已核对 PID/starttime/PGID 的测试进程发 `SIGKILL`，卸载自有 ext4，删除自有 dm/loop，将同一 backing file 挂到不同 loop 后重建 dm、重挂载，再验证 fsync 过的 sentinel 没有保留完整 payload，并冷验证故障前已同步的 Native 数据。

这些场景只覆盖 Native checkpoint 目录发布，不覆盖 Raft `publishSnapshot`、Authority/WAL 的其他 fsync 点、跨进程 writer lease 或数据 backend。

## 安全设计

runner 仅接受已存在且解析为 `/srv/compactfs-xfs/disk4` 的工作根，并使用 128 位随机 token：

- 工作目录：`cpfs-blockfault-<token>`；
- 证据目录：`cpfs-blockfault-evidence-<token>`；
- backing file、coord 文件和 ext4 mount 都在本次工作目录下；
- dm 名称和 UUID 绑定同一 token；
- 进入私有 mount namespace 并将 mount propagation 设为 private。

创建和故障切换前逐项核验：

- backing file 由 `O_CREAT|O_EXCL|O_NOFOLLOW` 创建，记录 dev/inode/UID/GID/size；
- loop sysfs backing path 与 backing file 的 dev/inode 一致，且 `losetup -j` 只有一个自有结果；
- dm sysfs 名称、UUID、mapper target、底层 loop major:minor 与表均匹配；
- `/proc/self/mountinfo` 中 target、ext4 类型和 mapper source 精确匹配；
- 测试子进程是独立 PGID leader，argv 指向本次构建的 test ELF；信号前复核 PID、starttime 和 PGID；
- 总告警、命令、协调事件和子进程等待都有上限。

清理依次停止自有子进程、恢复/卸载自有挂载、删除自有 dm、detach 当前仍指向自有 backing 的 loop、按记录的 dev/inode 删除 backing，最后才删除本次工作根。任何所有权或身份不匹配都会保留现场并返回非零；证据目录不自动删除。清理增强还覆盖“drop-writes reset 已删 dm、但尚未 detach loop”这类中断状态，不会因前一步失败跳过独立的自有 loop 清理。

## 环境与命令

本机验证环境：

- Linux `6.12.0-211.73.1.el10_2.x86_64`；
- Go `1.26.0`；
- dmsetup driver `4.50.0`，device-mapper library `1.02.210-RHEL10`；
- util-linux `2.40.2`；
- `/srv/compactfs-xfs/disk4` 为独立 XFS。

前置条件为 root、`dm_flakey` 已加载（runner 不自动 `modprobe`）、至少两个可用的自有 loop attachment 槽位，以及没有其他 bench/故障测试占用目标盘。runner 的 `--yes` 是操作确认，不替代调用方检查活动 benchmark。

```sh
/usr/sbin/modprobe dm_flakey

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-native-block-fsync.py \
  --yes --scenario fsync-error --size-bytes 134217728 \
  --timeout 300 --event-timeout 45 --build-timeout 180

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-native-block-fsync.py \
  --yes --scenario drop-writes-crash-reset --size-bytes 134217728 \
  --timeout 300 --event-timeout 45 --build-timeout 180
```

runner 内部使用以下环境构建测试 ELF：

```sh
CGO_ENABLED=0 GOWORK=off go test -c -o <evidence>/native-block-fault.test ./fs/meta
```

真实运行必须避开 `/data1` 和其他 benchmark。设备创建只允许位于 `/srv/compactfs-xfs/disk4` 的唯一自有工作目录。

## 结果

本节在最终复跑后更新为当前 harness、测试名和二进制绑定结果。下面两条是最终命名与清理增强前的真实成功观察，只用于说明块层行为和证据限制，不能替代最终复跑：

| 场景 | 原始 report | SHA-256 | 观察 |
| --- | --- | --- | --- |
| `fsync-error` | `/srv/compactfs-xfs/disk4/cpfs-powerloss-evidence-6394cf36babae2eec633c1829b4f9779/report.json` | `aebdd56aaa79c16647fee3af615b6855efd6ebf3ede8c5744cb1165c8068354f` | 目录 fsync 返回 `input/output error`；注入与冷重开测试 PASS；`cleanup_safe=true` |
| `drop-writes-crash-reset` | `/srv/compactfs-xfs/disk4/cpfs-powerloss-evidence-f963efda03c4818fd4ab8646a1c70b90/report.json` | `7d020f1be8847bd6bb5c028995b41c9d06e1c1265fc39e29c6c4275c1482bda6` | 故障窗口 file/目录 fsync 返回成功；路径仍在但 50-byte payload 全零；冷重开测试 PASS；`cleanup_safe=true` |

上述两次使用同一测试二进制 SHA-256 `f6d8a5ef8d9c8010f1569e41facf24fcef81362a88bc3273ced9bddb5f3760db`。旧证据目录名含 `powerloss`，是开发中的历史命名；本文和新脚本不用该名称描述证明范围。

最终复跑还应保存：

- 每次 report、`commands.jsonl` 和测试日志的 SHA-256；
- 运行前后 `losetup -a`、`dmsetup ls --tree` 的空结果；
- worktree HEAD/status、测试二进制 SHA-256、内核和 boot ID；
- 每个场景至少三次重复，任一失败都保留证据，不覆盖历史。

## 能证明什么

`fsync-error` 的真实观察支持：

- `error_writes` 已作用于自有 mapper，独立 raw write/fsync 得到 errno 5；
- checkpoint rename 后，实际元数据目录 fsync 从块层返回 `EIO`，而不是在 seam 中构造的错误；
- Compact 返回该 `EIO`，后续屏障和 Close 保持 sticky failure，引擎未继续写；
- 显式卸载并通过新的 loop/dm attachment 重建自有块栈后，故障前已 Sync 的 Native KV 可冷重开，后续写与 Sync 成功。

`drop-writes-crash-reset` 的真实观察支持：

- `drop_writes` 表在 Native 目录 fsync 和 sentinel 写入窗口生效，调用返回成功；
- 经 `SIGKILL` 和完整自有 loop/dm/ext4 重建后，fsync 过的 sentinel 没有保留完整 payload；
- 故障前已持久化的控制文件仍可读，Native baseline 可冷重开并继续写/同步。

## 不能证明什么

两个场景都**不是掉电测试**。它们保留运行中的内核、NVMe 驱动、宿主页缓存和同一 backing file，因而不能证明：

- 物理掉电、内核崩溃、真实机器重启或存储控制器掉电；
- torn write、任意扇区重排、易失写缓存丢失或任意 crash 后的页顺序；
- 机器重启后某个 rename 的耐久性；
- `drop_writes` 会让 fsync 返回失败；实际观察是成功；
- `drop_writes` 会删除目录项；实际观察中 sentinel 路径和长度仍在，但 payload 是全零；
- 该结果可外推到 Raft Authority/WAL、`publishSnapshot` 或所有 metadata fsync 点。

`dm-flakey drop_writes` 在运行内核里提前结束写 bio，能够验证测试是否会发现“调用成功但内容未持久”的静默写丢失；它不能生成真实设备掉电时的顺序与 torn-write 组合。因此测试名、报告 `mode` 与本文均使用“真实块层 fsync 错误”“写丢弃加进程强杀和自有块栈重建”等限定表述，不使用“掉电验收”。

## 复跑清理检查

每次结束必须核对：

```sh
losetup -a
dmsetup ls --tree
```

两者应无本次资源残留；`report.json` 的 `cleanup_safe` 必须为 `true`、`cleanup_errors` 必须为空。证据目录按设计保留，人工清理需先核对 token、路径和操作者归属，不能使用 `losetup -D`、宽泛 `umount` 或目录 glob 删除。
