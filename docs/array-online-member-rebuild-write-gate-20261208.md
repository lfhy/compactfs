# RAID/EC 在线成员替换与重建窗口写入门禁（2026-12-08）

这份记录绑定提交前的 `6d6e75ec` 之后工作树，只新增一个 `fs/backend` 回归测试，
不改变阵列格式、superblock/CPFSAO01、owner marker、确认边界或写入语义。

## 为什么需要这一步

既有 `TestArrayLevelsRecoveryAndRepair` 覆盖“损坏分片 → 降级读 → Repair →
成员下线 → 重开仍可读”，`TestArrayDedupRejectsMissingPartsAfterPartialRepair`
覆盖“替换一个成员后只 Repair 一个对象、另一个对象缺分片必须 fail closed”。
`TestArrayConcurrentRepairDifferentKeyWriteProgresses` 覆盖“暂停对象 A 的分片
发布时，不同 stripe 的对象 B 可以写入”。

仍未显式锁定的组合是：**成员在线替换（阵列进程不重启、成员返回空目录）期间**，

1. 选中该成员的对象写入必须 fail closed，且任何成员都不能出现可读 record；
2. 不选中该成员的对象写入应当继续，并且只落在健康成员上；
3. 已存在对象在窗口内仍可降级读；
4. 用 foreground `Repair` 重建成员后，同一写入必须成功，并且重建成员真正持有
   superblock 与自己的分片（否则“能读”不等于“恢复耐久性”）。

## 测试

`fs/backend/array_test.go: TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability`

覆盖 `raid1(3)`、`raid5(4)`、`raid6(5)`、`raid10(6)`、`raid50(6,g=3)`、
`raid60(8,g=4)`、`ec(6,4+2)`。`raid0` 排除：单成员丢失本身不可恢复，没有
“重建窗口内继续写”的语义。

每个布局内：

- 用 `sha256(key)` 的成员选择函数找两个选中成员 0 的 key（seed/next），以及在
  条带布局中额外找一个不选中成员 0 的 key（other）；
- 写 seed 后把 `faults[0].Memory` 替换为全新 `Memory`（在线替换、成员为空）；
- `Put(next)` 必须返回 `ErrArrayUnavailable`；
- 逐成员 `Stat(arrayRecordKey(next))` 必须是 `ErrNotFound`，阵列级 `Stat(next)`
  也是 `ErrNotFound`：失败的写入不能通过分片残留变成可见对象；
- 条带布局下 `Put(other)` 必须成功并可读回：故障按 stripe 隔离，不是全局停写；
- `readArray(seed)` 在窗口内仍返回原内容（降级读）；
- `Repair(seedKey)` 成功后 `Put(next)` 成功、`next` 与 `seed` 读回一致；
- 重建成员必须存在 `arrayPrefix+"superblock"`，`next` 的每个选中成员都必须
  持有 `record.partKey(pos)`。

## 验证

```text
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -run '^TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability$' -count=1 -v
CGO_ENABLED=0 GOWORK=off go test ./fs/backend -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/backend -run '^TestArrayRebuildWindowRejectsWritesAndRestoresFullDurability$' -count=1
```

结果：7 个布局子测试全部 PASS；`fs/backend` 整包 PASS（6.997s）；race 定向 PASS。

## 边界（不要外推）

- 这是同进程、内存成员后端上的**在线替换 + 前台 Repair** 证据，不是物理磁盘
  掉线、热插拔、真实 IO 错误、torn write 或掉电证据。
- 没有后台 rebuild/reshape 任务；`Repair` 仍按对象、在前台、要求所选组全部
  成员可写。窗口内其它对象的写入仍受各自 stripe 成员状态约束。
- 没有改变“写入要求所选组全部成员成功”的确认规则，也没有允许降级写。
- 跨进程并发写仍由 owner marker（`ImmutableOwnerStore`）串行化；本测试不覆盖
  跨进程替换竞争、旧 Writer 互操作或跨目录原子性。

