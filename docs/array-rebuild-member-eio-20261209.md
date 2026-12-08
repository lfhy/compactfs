# RAID/EC 重建期间未声明成员 EIO 的失败封闭与恢复（2026-12-09）

## 范围

新增 `TestArrayRebuildUndeclaredMemberEIOFailsClosedAndResumes`
（`fs/backend/array_rebuild_member_eio_test.go`），覆盖
`raid1/5/6/10/50/60/ec`：每个成员都是真实 `backend.Local` 目录，替换成员 0 的整棵
树后启动真实后台 `RunRebuild`。测试先让一次 repair 初始化替换成员的 superblock，
随后把**替换成员本身**切换为持续返回 `EIO` 的故障成员。故障覆盖该成员的
`Get/Stat/Put/PutImmutable/Delete/List`，其余成员保持不变。

这是同宿主注入式故障证据，不是物理热插拔、设备 EIO、torn write、跨机或掉电资格；
`arrayRebuildStepHook` 是测试窗口，不是产品可用性承诺。

## 断言

1. 故障注入后，`RunRebuild` 必须以携带注入 `EIO` 的错误停止，不能报告完成。
2. 持久化重建状态必须是 `failed`、`Failed=1`、`LastError` 包含注入错误，且
   `UnavailableMembers`/ `PendingRepairs` 为空——未声明的 EIO 不允许被当作可跳过
   repair。
3. 故障期间全部 seed 对象仍能读回：替换成员只算一个丢失成员，冗余足够。
4. 与重建重叠的写必须二选一：要么确定失败并同时满足
   `errors.Is(err, ErrArrayUnavailable)` 与 `errors.Is(err, syscall.EIO)`，要么成功且
   逐字节读回；测试要求至少出现一次确定失败。没有“静默成功但数据缺失”。
5. 清除故障后，用**同一个 state 目录**再次 `RunRebuild` 必须收敛：`complete`、
   `Failed=0`、无 pending/unavailable、替换成员 superblock 存在。
6. 收敛后全部 seed 读回一致，并用同一组 Local 重新打开阵列再读一遍。

## 实测

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRebuildUndeclaredMemberEIOFailsClosedAndResumes$' -count=3 -timeout 300s
```

单轮 PASS 1.15s（raid1 0.13s、raid5 0.16s、raid6 0.17s、raid10 0.13s、raid50 0.19s、
raid60 0.17s、ec 0.19s）；`-count=3` PASS 3.268s。`go test ./fs/backend` 包级结果与本
提交一起记录。

## 与既有证据的关系

- 已有 `TestArrayRealLocalWritesDuringRebuild` 覆盖重建窗口内持续写；本测试补的是
  “成员在重建中开始 EIO”时的失败封闭和同状态目录恢复。
- 已有 device-mapper 成员 EIO 测试覆盖真实块设备故障下的直接写；本测试是 Local
  成员在后台重建路径上的注入故障，两者不互相替代。
- 仍未覆盖：物理设备 EIO 与重建的组合、真实热插拔、torn write、跨机、掉电、
  24h retention 与正式性能。

