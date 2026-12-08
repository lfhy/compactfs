# RAID/EC 重建期间在线故障与持续写（2026-12-09）

## 范围

新增 `TestArrayRealLocalOnlineFaultWritesDuringRebuild`
（`fs/backend/array_rebuild_online_fault_write_test.go`），把两件事组合在真实
`backend.Local` 成员目录上：

1. 成员 0 是已清空的替换成员，后台 `RunRebuild` 正在重建；
2. 重建开始后，成员 2 被整体移走并在原路径留下普通文件，同时通过
   `UnavailableMembers` 显式声明不可用。

覆盖 `raid10`（6 成员）和 `ec(k=4,m=2)`（6 成员）。测试只在替换成员已初始化
superblock 后注入第二个成员的在线故障，避免把“重建还没开始”当成故障窗口。

这是同宿主真实 Local 目录与显式 detach 的组合证据，不是物理 EIO、热插拔、
torn write、跨机或掉电资格；`arrayRebuildStepHook` 是测试窗口，不是产品可用性
承诺。

## 断言

- 对 `raid10`，每个对象只选择部分成员：
  - 选中不可用成员 2 的写入必须确定返回 `ErrArrayUnavailable`，任何成员都不得
    发布可读 record；
  - 不选中成员 2 的并发写入必须成功、逐字节读回，并覆盖 4 个并发 writer；
- 对 `ec(k=4,m=2)`，每个 key 都选择全部成员，因此只能验证 fail-closed 一侧；
  重建仍必须完成，并把该 key 的 `m2` 记入 `pending_repairs`。
- 两个故障并存期间，18 个 seed 对象必须全部可以读回：`raid10` 使用另一镜像，
  EC 使用剩余 data/parity。
- 首次重建必须 `complete/Failed=0`，`pending_repairs` 中每个 key 只列出 `m2`。
- 恢复成员 2 后，用同一 state 目录重跑必须清空 pending、补齐 superblock、分片和
  record，全部 seed 与并发写入逐字节读回并通过逐成员 SHA 校验。
- 重新打开全部 Local 成员目录后仍需读回同样内容，证明收敛不是进程缓存视图。

## 实现修复

容忍重建原先虽然跳过不可用成员的 superblock/分片/record 写入，但以下路径仍会
直接访问该成员并失败：

- `beginMutation` 固定在第 0 个成员上获取 persistent owner marker；
- `readRecordForMutation` 固定读取所有选中成员；
- `decode` 固定读取所有镜像/数据/parity 成员。

本步引入仅供 `repairWithSkip` 使用的 skip-aware 路径：

- `beginMutationSkipping` 在首个未被声明跳过的成员上获取 owner marker；全部成员
  都被跳过时返回 `ErrArrayUnavailable`；
- `readRecordModeSkipping` 不读取声明成员，但对所有未声明成员保持原有
  strict/divergence/read-error 语义；
- `decodeSkipping` 把声明成员当作 erasure，镜像布局读取存活副本，EC 布局用剩余
  data/parity 重建。

普通 `Put`/`Get`/`Delete`/`Repair` 仍传 `nil` skip 集，行为不变。没有格式、
version、Sync、RF3、Lease/Fencing 或写确认边界变更。

## 实测

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRealLocalOnlineFaultWritesDuringRebuild$' -count=3
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run 'TestArrayRealLocalOnlineFaultWritesDuringRebuild|TestArrayRebuildUndeclaredMemberEIOFailsClosedAndResumes|TestArrayRebuildTolerantUnavailableMembers'
```

本轮结果：focused `-count=3` PASS 1.715s；`fs/backend` 包级 PASS 10.678s；
focused race PASS 3.485s。

## 边界与后续

- 声明由 operator 提供，测试不会从错误自动推断不可用成员；如果成员实际仍可写，
  普通写路径仍按原规则选中它，运维必须只声明真正停写/不可达的成员。
- 未声明成员在任何 skip-aware 读、owner marker、分片或 record 写入上失败仍会
  失败封闭。
- 物理设备 EIO 与重建的组合、真实热插拔、torn/short write、commit-record 主发布
  后失败收敛策略、长稳态重建吞吐、跨机、掉电、24h retention 和正式性能仍 OPEN。
