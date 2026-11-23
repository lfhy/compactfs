# Authority 块层故障证明门禁（e67b933）

日期：2026-11-23。本文记录提交
`e67b933ce24a477f07bca705ac3ccee82ff85720` 对
`scripts/verify-authority-block-fsync.py` 的 drop-writes 证明加固。它证明了
runner 和报告门禁能够拒绝“fault 未生效”“fsync 后试图写入仍在页缓存中”“排空前
恢复 normal”“换错 backing/loop/dm/ext4”等假阳性；它不证明真实 Authority/WAL
块层故障已经通过，因为本次没有创建 loop、dm-flakey 或 ext4。

## 结论

- 新增 `drop_reset_proof` v2 及独立的 `drop_sentinel` v1 证明；外层报告仍为
  `compactfs-authority-block-fault-report-v1`，嵌套字段只做加法兼容。
- 旧版只有布尔值的 `drop_reset_proof` 被拒绝；缺字段、版本错误、类型错误、
  非空 `errors`、任意哈希或不一致派生值均 fail closed。
- `drop-writes-crash-reset` 的 sentinel 在 fault 前建立，激活 drop-writes 后
  用同长度不同正文覆盖并执行文件、目录 fsync；冷重挂后必须仍为原 baseline、
  inode 不变、attempted 未持久，文件系统 UUID 与 backing dev/inode 不变。
- reset 必须由普通 `umount` 在 drop-writes 仍有效时成功完成；`-l`、`-f`、
  非绝对可执行路径、错误 executable SHA 或错误参数均被拒绝。恢复 normal 前必须
  证明 mount 已消失，随后移除 dm、detach old loop、以新 loop 重挂同一 backing，
  并要求新 mount ID、一致 sector 几何与精确文件系统身份。
- `PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-authority-block-fsync_test.py -v`
  在 Python 3.14.8 上为 67/67 PASS；两个 dry-run 入口均 exit 0，未创建任何设备。
- 当前结论仍只是静态证明门禁。`fsync-error`/`drop-writes-crash-reset` ×
  `namespace`/`snapshot` 的真实块层矩阵尚未执行，不能更新验收矩阵的 PASS。

## 被拒绝的假证明

### Sentinel 与 fault 效力

`drop-writes` 只丢弃之后的写入，不能让一个从未生效的实验自动成为“成功返回的
payload 没有持久”。因此 baseline 必须在正常 dm 模式、fault 激活前创建并完成
readback。激活后，runner 重新打开同一路径，要求：

- 仍是普通文件且长度不变；
- 使用固定 token 和 `baseline`/`attempted` 两个同长度但不同正文的确定性 payload；
- attempted 覆盖发生在 `drop-writes` 表已生效之后；
- 文件 fsync 和父目录 fsync 都成功；
- 覆盖前后 dm table、mapper real device 和 mode 都仍属于本 runner。

冷重挂后读取同一路径。只有 baseline 精确保留、attempted 未出现、inode 与
baseline 相同，且文件系统 UUID、device 与 backing dev/inode 一致时，proof 才算
成立。`attempted-persisted`、`unexpected-payload`、`inode-changed`、缺失文件或
任意观察错误都不构成证据。

### 排空与 reset 顺序

runner 先确认 mount 属于预期 dm mapper，再以解析后的绝对 `/usr/bin/umount`
和精确的两参数 argv 执行普通卸载。lazy/force 卸载、从 PATH 找到的近似路径、
错误可执行文件 SHA、仍存在的 mount 或只记录“已卸载”的布尔声明都被拒绝。

卸载后 dm 仍必须为 `drop-writes`，从而证明“unmount 后、恢复 normal 前”没有
提前排空窗口。随后 runner 校验 backing 身份，移除 owned dm，detach old loop 并
确认 sysfs backing 为空；同一 backing 通过另一个 loop 重挂后，dm table 的 sector
数、mapper real device、mount source 和 mount options 都必须一致，同时 cold
mount ID 必须不同于故障前。四项派生条件全部为真才允许报告通过：

```text
unmounted_while_drop_writes_active
writeback_drained_before_normal
page_cache_dropped_before_normal
same_backing_dev_inode
```

这里仅证明该 loop/dm/ext4 测试块栈上的 reset 顺序和观测；它不能证明物理掉电、
宿主/kernel 崩溃、torn write、控制器缓存丢失或重排，也不能证明 Raft 多节点分区。

## 报告契约

`drop_reset_proof` 的精确字段集合为 `format`、`sentinel`、`unmount`、`reset`、
`derived`、`errors`。sentinel、unmount、reset 各自带版本化格式；proof 不信任
这些子对象内的 summary 布尔值，而从 path/token、mountinfo、dm table、loop
backing、executable SHA、fsync 结果、冷读 payload 与 inode 重新推导。

报告兼容策略被机器化记录为：

```json
{
  "base_report": "compactfs-authority-block-fault-report-v1",
  "drop_reset_proof": "compactfs-authority-drop-reset-proof-v2",
  "legacy_drop_reset_booleans_accepted": false,
  "compatibility_mode": "v1 additive fields with mandatory versioned drop-reset proof"
}
```

读取旧报告的工具可以忽略新增字段；但执行或验证本次 drop-writes 场景的工具若
只看到旧布尔字段，必须拒绝，而不是把“有字段”当作“故障已证明”。

## 测试与入口

本次实际运行：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-authority-block-fsync_test.py -v
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-authority-block-fsync.py \
  --case namespace --scenario fsync-error
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/verify-authority-block-fsync.py \
  --case snapshot --scenario drop-writes-crash-reset
```

结果为 Python 67/67 PASS，两个 dry-run 均 exit 0、`mode=dry-run`，没有进入
`--execute`。runner 的 dry-run 仍要求工作根精确为
`/srv/compactfs-xfs/disk4`，拒绝 `/data1`、非唯一 run root、报告覆盖和源树内输出。

文件 SHA-256：

| 文件 | SHA-256 |
|---|---|
| `scripts/verify-authority-block-fsync.py` | `f85d7ac91c5f4d3288b93e08cf3f7de313cd20c9011a77fcbad5b414c6de7d78` |
| `scripts/verify-authority-block-fsync_test.py` | `26acc928a4fa5c92f958c44431f0451d226bcd595977174666f358576028a1e9` |

## 后续真实门禁

正式 benchmark、FUSE、RAID/EC、NBD、VM、profile 和其他回环/块层重负载全部退出后，
才可在 `/srv/compactfs-xfs/disk4` 的隔离目录依次执行
`namespace`/`snapshot` × `fsync-error`/`drop-writes-crash-reset`，每格至少三轮。
每个 PASS 必须同时具备 `success=true`、`cleanup_safe=true`、空 `errors` 和
`cleanup_errors`、完整 command/event chain，以及 loop/mount/dm/mapper 的空终态。

即使四格全部通过，也只升级 Authority/Raft WAL 与 namespace/snapshot publication
在“同一存活 kernel、宿主和页缓存”下的块层故障证据。它仍不覆盖物理市电掉电、
kernel crash、真实重启、torn write、控制器缓存重排、跨物理机网络分区或性能资格。
