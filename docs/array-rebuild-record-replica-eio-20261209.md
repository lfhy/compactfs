# RAID/EC 重建期间 commit-record 副本发布失败收敛（2026-12-09）

## 结论

在真实 `backend.Local` 成员上，把空替换成员接入后台重建后，只让替换成员的
`cpfs-array/v1/objects/<hash>` commit-record 发布返回注入的 `syscall.EIO`，而
superblock 和所有 part 写入仍成功：

- `RunRebuild` 返回 `ErrArrayUnavailable` 包裹注入 EIO，持久状态为
  `failed/Failed=1`，`cursor` 保持 `""`、`processed=0`，失败 key 记录在
  `last_error`；
- 替换成员没有该 key 的 commit record，至少一个兄弟成员已经发布同一 record；
  fault 未清除前 `Stat` 继续 `ErrArrayUnavailable`，不会把缺一份 record 的对象
  当作完整持久化；
- 清除 fault 后，用同一 `state_dir` 续跑会从失败 key 重做，最终
  `complete/Failed=0`、`pending_repairs` 为空；8 个 live 对象和 1 个 tombstone
  的 record 在全部选中成员上逐字节一致，live payload 全部读回，tombstone
  `Get` 保持 `ErrNotFound`，重开数组仍一致。

这条补的是**重建路径**上的 record 副本失败窗口。已有的
`TestArrayPartialRecordReplicationConvergesOnRealLocal` 已覆盖普通
`PutImmutable` 的主发布成功后 record 副本失败，以及缺副本时 `Stat` fail
closed、fault 清除后 `Stat` 收敛；本次不重复那组证据，也不改生产代码。

## 测试

`TestArrayRebuildCommitRecordFaultFailsClosedAndResumes`
（`fs/backend/array_rebuild_record_fault_test.go`）：

- 布局：`raid10`（6 成员）和 `ec(k=4,m=2)`（6 成员）；
- 每个布局使用独立目录下的真实 `backend.Local` 树，先写入 8 个 live 对象
  和 1 个 tombstone；所有 key 的布局都选中成员 0；
- 将成员 0 目录替换为空目录，启动 `RunRebuild`；
- 仅对成员 0 的 `/objects/` 记录写注入 `EIO`，parts 和 superblock 正常落盘；
- 断言失败状态、durable cursor 不越过失败 key、兄弟 record 存在而替换成员
  `ErrNotFound`、fault 期间 `Stat` fail closed；
- 清除 fault 后用同一 state 目录续跑，断言 `complete/Failed=0`、pending 为空、
  每个 key 的 record 字节一致、live 读回、tombstone 隐藏、重开读回一致。

## 验证

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend \
  -run '^TestArrayRebuildCommitRecordFaultFailsClosedAndResumes$' -count=3
PASS 0.662s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend \
  -run '^TestArrayRebuildCommitRecordFaultFailsClosedAndResumes$' -count=1
PASS 1.341s

CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
PASS 16.000s
```

`-v` 输出：raid10 在 `chunks/rebuild-record-03` 失败、ec 在
`chunks/rebuild-record-00` 失败，两次均为 `cursor="" processed=0`；续跑均
`total=9 processed=9 repaired=8 failed=0`。

## 边界

- 确定性进程内注入，不是物理设备 EIO、热插拔、短写/撕裂写或掉电；
- 只证明同一数组实例与重开后的 Local 目录收敛，不是跨机、24h 或正式性能；
- 未修改 `CPFSAO01`/superblock/part/rebuild sidecar 格式、`Put`/`Get`/
  `Delete`/`Repair` 的确认边界、Sync、RF3、Lease/Fencing；
- 重建尚未修复的对象在故障期间仍由未受影响的成员提供降级读；物理成员整盘
  丢失与重建并发故障仍需设备级证据。
