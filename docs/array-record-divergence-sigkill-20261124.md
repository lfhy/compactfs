# Array tombstone divergence and SIGKILL boundary validation（2026-11-24）

## 范围

本记录覆盖两件相互独立但同属 Array 记录一致性的工作：

1. `readRecord` 在存在多份 **不同 representation 的 tombstone** 时 fail closed。此前只比较 live record，多个不同 tombstone 会按第一个被读到的副本折叠为 `ErrNotFound`，掩盖“两次不同 generation 的删除”或“旧 tombstone 晚于已确认重建”的歧义。
2. RAID0/1/5/6/10/50/60/EC 的 **持久边界 SIGKILL 矩阵**：主 record 发布后、一个副本发布后另一副本写入中、Delete tombstone 已复制而 part 清理中断。

两者都是 `fs/backend` 的离线与进程内一致性边界，不改变 `CPFSAO01`、superblock、part key、锁 key 或卷格式。

## 绑定与代码位置

- 基线提交：`f66f46f`（本次改动尚未提交；文档、代码与测试的 SHA-256 见下）。
- 变更文件：
  - `fs/backend/array.go`：`readRecordMode` 在解析到第二份 tombstone 时比较 representation，不同即返回 `ErrArrayUnavailable` 包裹 `ErrArrayRecordDivergence`。
  - `fs/backend/array_mixed_tombstones_test.go`（新增）：真实 Local 成员 + ordinary Put/Delete 产生记录，重放全部成员排列。
  - `fs/backend/array_crash_process_linux_test.go`（新增）：真实独立子进程与 `SIGKILL`。
  - `fs/backend/AGENTS.md`、`codemap/flows.md`：同步记录规则。
- SHA-256（改动时）：
  - `array.go` `e10220835777e7e2434f5f55980fa316d67ffe786d08f144bc20e0fcd26b5248`
  - `array_mixed_tombstones_test.go` `dde41d958c4ce847560998d382e381ca57c7e2573c1345fccc38d2ab4c330c25`
  - `array_crash_process_linux_test.go` `5aee62497ca91461d9fa77595faddd8e0c870020ede4881407584ef8422517a3`
  - `AGENTS.md` `03b1e20addbcc0e277a376ad888378da19955e63cbc93c86ddd0305bab5a2cba`
  - `codemap/flows.md` `790aa86535444d38ae15b57e55b931def94dead9d68de07de2b3f9dd86d64bf0`

## 语义

- 所有可达 live record 必须字节一致；tombstone 只有与它们同一 representation（digest、size、partSize、stripe、modified、shard hashes，忽略 deleted 位）时才可优先。
- 现在追加：**多个 tombstone 之间也必须 representation 一致**。两份不同 tombstone 即使没有任何 live record 也返回 `ErrArrayUnavailable` + `ErrArrayRecordDivergence`，不做“全部已删除”折叠。
- 同 representation 的重复 tombstone（部分 Delete 的精确中间态）仍可被 Repair 收敛为 `ErrNotFound`。
- 该保护不引入 generation/epoch，也不判断哪一份是最新；离线恢复必须先停写，把选定的完整 record 原字节显式发布到全部选中成员。

## 测试与命令

环境：Linux `6.12.0-211.73.1.el10_2.x86_64`、2× Xeon Gold 6336Y（96 逻辑 CPU）、`MemTotal=461141080 kB`、Go `1.26.0`、Git `2.52.0`；所有成员均为 `t.TempDir()` 下的独立 Local 目录，无外部设备、无 `/data1` 访问。

```sh
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 nice -n 19 ionice -c 3 \
  go test -p=1 ./fs/backend -run '^TestArray(DistinctTombstonesFailClosedInEveryMemberOrder|RepeatedMatchingTombstonesStillHideSameLiveRecord)$' -count=5 -timeout=3m
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 nice -n 19 ionice -c 3 \
  go test -p=1 ./fs/backend -run '^TestArrayProcessSIGKILLMutationBoundaries$' -count=10 -timeout=5m
CGO_ENABLED=1 GOWORK=off GOMAXPROCS=2 nice -n 19 ionice -c 3 \
  go test -p=1 -race ./fs/backend -run '^TestArrayProcessSIGKILLMutationBoundaries$' -count=3 -timeout=5m
CGO_ENABLED=0 GOWORK=off GOMAXPROCS=2 nice -n 19 ionice -c 3 go test -p=1 ./fs/backend ./fs/chunk -count=1 -timeout=5m
CGO_ENABLED=1 GOWORK=off GOMAXPROCS=2 nice -n 19 ionice -c 3 go test -p=1 -race ./fs/backend -count=1 -timeout=8m
CGO_ENABLED=0 GOWORK=off go vet -p=1 ./fs/backend
```

结果（本机实测）：

- tombstone 排列矩阵：8 个成员顺序组合（T_A/T_B/live 全排列 6 种 + 两个重复 tombstone 排列）全部 fail closed；Get/Stat/List/Repair/Put/PutImmutable/Delete 逐一核对，成员 record 与整个对象树原字节不变。`-count=5` PASS。
- 同 representation 重复 tombstone：Get 返回 `ErrNotFound`，Repair 收敛 tombstone，`-count=5` PASS。
- SIGKILL 矩阵：22 个子用例全部 PASS（`raid0` 2、`raid1` 3、`raid5` 3、`raid6` 3、`raid10` 2、`raid50` 3、`raid60` 3、`ec` 3），单次约 0.32–0.42 s；`-count=10` PASS；race `-count=3` PASS。
- `fs/backend` + `fs/chunk` 全包 PASS；`fs/backend` 全包 race PASS（约 19.6 s）；`go vet` PASS。

每个 SIGKILL 子用例都核验：

1. 子进程确实收到 `SIGKILL`（`WaitStatus.Signaled` 且信号为 `SIGKILL`），且无任何输出（含 race 报告）。
2. 重开后崩溃 owner marker 让 `Repair` 返回 `ErrArrayBusy`。
3. 两份 representation 的 shard 都存在且逐片校验通过（主 record 边界与副本边界）。
4. live record 分叉时 Get 返回 `ErrArrayRecordDivergence`，`Put` 仍被 marker 挡住。
5. 错误 fingerprint 的 `RemoveMutationLock` 返回 `ErrOwnerChanged` 且不改动 marker；正确 fingerprint 清理成功。
6. 显式选择一份完整 record 原字节发布到全部成员后 Repair 成功并读回；或 tombstone 经 Repair 收敛、Delete 重试完成 part 清理。
7. 再次重开 Array 后读回同一结果。

## 限制

- 这是**进程内/同机**持久边界测试：`SIGKILL` 只杀子进程，宿主、页缓存和磁盘仍在，不等同于物理掉电、torn write 或控制器缓存重排。
- 子进程与父进程使用同一编译产物和同一套 Local 实现；不证明旧二进制在线互操作。
- owner marker 没有 TTL/owner 身份，清理必须由运维在停写前提下手动执行；测试中的清理不代表自动恢复。
- RAID0 宽度为 1、RAID10 宽度为 2，因此只覆盖实际存在的 record 边界；`replica` 边界仅对宽度 ≥ 3 的布局执行。
- 本矩阵不覆盖 RF3 数据服务、Meta Raft、FUSE/NBD 或压缩/去重路径；这些由各自证据覆盖。
- 运行期间宿主上仍有其他开发/验证活动（包括另一个 100k evidence run），不是隔离性能测量，也不产生任何吞吐结论。
