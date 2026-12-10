# RAID/EC 重建期 bounded duration/overwrite harness（2026-12-10）

## 目的

已有 `BenchmarkArrayRebuildSustainedWrite` 只在替换成员恰好重建时创建固定数量的新
对象，最多 100,000 个。它无法表达 2–4 小时持续写，也没有覆盖“固定对象集在重建期间
反复覆写”的场景；直接把对象数无限增大又会突破用户给定的单个独立矩阵
1,000,000 文件/操作记录上限。

本步只修改诊断 harness 和边界测试，不改阵列写路径、卷格式、Sync、RF3、Lease、
Fencing、CAS 或确认边界。

## 行为

新增输入：

- `CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE=create|overwrite`。默认 `create`。
- `CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION=1s..4h`。设置后隐含
  `overwrite`；显式配成 `create` 会被拒绝。
- `CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL=0..1s`。可选地给每个 writer 的每次
  overwrite 加节流，让长时间窗口仍能落在操作上限内。
- `CPFS_ARRAY_REBUILD_BENCH_LAYOUT=both|raid10|ec`。默认 `both`；长矩阵可拆成
  单布局独立留证运行。

`overwrite` 复用 seed 的固定 key 集，每个 key 只归属一个 writer；因此
`seed` 记录数 + overwrite 尝试次数就是矩阵操作数，不会因为多轮覆盖扩大文件集合。
每个 writer 的最后一版 payload 是确定的，重建完成后按 key 逐字节读回。
harness 只保留每个 key 的最后版本号，读回时按 key 重新生成同样长度/内容的
payload；因此 100,000 个 key 不会在内存中各留一份 body（旧实现约 0.4 GiB），
矩阵内存与对象数解耦。

硬上限为 `1,000,000`：

- `create` 模式要求 `seed + concurrent <= 1,000,000`。
- `overwrite` 模式从 seed 记录数中扣除剩余额度，并在每次 `Put` 前用 CAS 预留一次
  操作；超过额度立即停止。
- 如果额度在 rebuild 完成前耗尽，benchmark 以失败结束，不能把未覆盖完整重建窗口的
  结果写成 PASS。
- 如果显式 duration 在 rebuild 完成前结束，同样失败并提示增大 duration 或降低写速。
- 如果 rebuild 在写窗口内完成，日志记录
  `record_operations_rebuild_covered=true`；否则该项为 false，且只有不带 duration
  的固定 `create` 旧模式允许继续等待 rebuild 后完成验证。

`create` 模式的旧行为、对象数上限、重建等待和全量读回保留。新增日志/指标同时记录
`write_ops`、`matrix_operations` 和是否覆盖完整重建窗口。

## 验证

配置边界：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run 'TestArrayRebuildSustainedConfigBoundsDurationAndOperations|TestSustainedOperationReservationStopsExactlyAtCeiling|TestSustainedCoverageRejectsCeilingOrShortDuration' \
  -count=3
# PASS 0.018s
```

受影响包：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend
# PASS 19.086s
```

真实 smoke（`CPFS_ARRAY_REBUILD_BENCH_OBJECTS=20`，5s duration，1ms interval）：

- 本文新增的 version-only 读回路径在 disk2 隔离根
  `/srv/compactfs-xfs/disk2/array-expected-smoke.87kPzo` 上复跑：raid10 45 matrix ops、
  ec 54 matrix ops，两者 `record_operations_rebuild_covered=true`、`complete/Failed=0`、
  20/20 逐字节读回。
- 单布局选择器已在 disk2 的 12-object/3s ec run 验证：仅执行 `ec`，40 matrix ops、
  `complete/Failed=0`、12/12 读回（`/srv/compactfs-xfs/disk2/array-layout-smoke.LSJBcF`）。

真实 disk4 smoke：

```bash
CPFS_ARRAY_REBUILD_BENCH_ROOT=<isolated disk4 dir> \
CPFS_ARRAY_REBUILD_BENCH_OBJECTS=20 \
CPFS_ARRAY_REBUILD_BENCH_WRITERS=2 \
CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS=4 \
CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT=2m \
CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION=30s \
CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL=2ms \
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^$' -bench '^BenchmarkArrayRebuildSustainedWrite$' -benchtime=1x -count=1 -v
```

结果：

| layout | mode | write ops | matrix ops | rebuild covered | rebuild | status | readback |
|---|---|---:|---:|---|---:|---|---|
| raid10 | overwrite | 15 | 35 | true | 51.6 ms | complete, 20/20 repaired, Failed=0 | 20/20 |
| ec(k4,m2) | overwrite | 21 | 41 | true | 109.0 ms | complete, 20/20 repaired, Failed=0 | 20/20 |

同一份 smoke 还跑了旧 `create` 模式：raid10/ec 均为 20 个新对象、40 个矩阵操作、
完整重建和 40/40 读回。两个隔离根分别是
`/srv/compactfs-xfs/disk4/array-duration-smoke-OQlV6l` 与
`/srv/compactfs-xfs/disk4/array-create-smoke-TpWF4v`。

## 边界

### 2–4h 窗口在 1,000,000 操作上限下的可达性

已记录的 100,000 对象重建窗口约为 8–13 分钟。重建窗口长度随 seed 对象数近似
线性增长；矩阵操作数固定为 `seed + overwrite attempts <= 1,000,000`。若要把
真实重建窗口做到 2 小时，按当前速率需要约 0.9–1.4M 个 seed 对象，已经越过
操作上限；即使取 900k seed，也只剩约 100k 次覆写，摊到 2 小时不足 14 ops/s，
不能称为重建期持续写负载。

因此本仓库在用户给定上限内**无法诚实地产生 2–4h 重建期持续写资格**。可执行的
最大窗口是 100k seed（约 8–13 分钟重建）加重建期间尽量高的覆写速率；结果必须按
实际 `rebuild-s` 记录，不能外推为 2h/4h。若将来需要真正的 2–4h 资格，必须先由
用户重新定义上限，或使用更大规模的真实阵列/源数据，而不是伪造对象计数。

- 上面的 smoke 只证明参数、覆盖窗口判定、真实 Local 重建和读回路径可用，**不是**
  2–4 小时长稳态或正式性能结果。
- 尚未运行 2–4h duration 矩阵；必须在 direct/session 正在运行的 soak 结束后，按磁盘
  空闲情况启动，并保留实际 elapsed、矩阵操作数、rebuild 状态和读回结果。
- duration 模式覆盖的完整重建窗口以日志中的
  `record_operations_rebuild_covered=true` 为准；没有该证据时不得宣称持续写贯穿重建。
- 仍然是同宿主 `backend.Local` 的空替换目录；不是物理热插拔、物理 EIO、短写/撕裂写、
  控制器/盘缓存掉电、跨机、24h 或正式性能资格。

