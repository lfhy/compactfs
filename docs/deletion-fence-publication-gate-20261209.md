# 删除围栏的提交点门禁（W3，2026-12-09）

基线 HEAD：`56a62017`（W1 控制记录、W2 快照版本已提交）。本步只实现“围栏生效后任何
发布提交都不能通过”，不启用在线 GC，也不删除 `--maintenance-gc` 的启动拒绝。

## 一、为什么必须放在 Transact prepare 内

`fs/replica/engine.go` 的 mapping 提交、`create-with-lease` 与 placement 索引发布都从
`Authority.Transact`/`TransactBatch` 的 prepare 回调进入。prepare 与 proposal 在同一个
Authority gate 内执行：

- 若在 gate 外先检查围栏，begin 可能落在“检查通过”和“真正提案”之间，发布仍会穿透；
- prepare 内读取的是已 Apply 的 durable 围栏，begin 的 Apply 返回后其后的 prepare 一定
  看到 active 状态。

W3 同时让 `BeginDeletionFence`/`EndDeletionFence` 在提案全程持有 Authority gate。这样
“已经在 prepare 中、尚未提案”的发布先于 begin 完成；begin 返回后新的 prepare 必然被
拒绝。测试用真实 weighted 单节点把一条 prepare 停在 payload 返回前，证明 begin 必须等待
这条发布完成，而不是插队。

## 二、实现

- `cmd/server/meta_service_generation.go`
  - `Admit` 先做原有 term/activation/incarnation/epoch generation 检查，再读取
    `DeletionFenceState()`；active 时返回 `EBUSY` 包裹
    `authority.ErrDeletionFenceActive`，错误是确定的（不是超时或 indeterminate）。
  - `AdmitSweep` 只做 generation 检查，供 GC 自己的 pruning 提交使用；它仍拒绝旧
    activation，避免失去 leader 的 Meta 在围栏下继续删除。
  - `Gate`/health 不读围栏：冻结写入不等于让 quorum 健康检查失败。
- `fs/cluster/placement`
  - `Store.SetAdmission`：在 `commitPrepare` 包裹的 Authority prepare 内调用，覆盖标量
    mutation（Put/Delete/volume 提交）和 `PublishBatch`。检查发生在任何本地 bbolt 写入、
    序号分配或则性发布之前；拒绝后不留下半提交。
  - `Store.SetSweepAdmission`：只有 `gcPrune` 的删除提交走
    `commitPrepareSweep`。若调用方忘记安装 sweep admission，回退到普通 admission（fail
    closed），不会变成无门禁删除。
  - admission 字段由 `RWMutex` 保护：Meta 每次新 activation 会重装闭包，提交路径不能在
    无同步的情况下读取函数指针。
- `cmd/server/meta_raft.go`
  - 产品 Meta 发布 Files 世代时，把 `generation.Admit` 安装为 placement 普通门禁，把
    `generation.AdmitSweep` 安装为 pruning 门禁。placement 的 scope 共享同一
    `storeState`，因此默认 namespace 与动态 namespace 都生效。

## 三、真实验证

`TestReplicatedDeletionFenceRefusesRealTransactPrepare`：

1. 启动真实单节点 weighted Authority（本机进程内、真实 bbolt/WAL/Raft）。
2. 一条真实 `Authority.Transact("namespace", prepare)` 在 prepare 内调用
   `generation.Admit`，然后停在 payload 返回前的测试栅栏。
3. 从另一个 goroutine 调 `BeginDeletionFence`；100ms 内必须不返回（gate 被在途 prepare
   占用）。
4. 释放发布：该提交必须成功（它有序地位于 begin 之前）。
5. begin 返回后再次发布：必须 `EBUSY` 且 `errors.Is(ErrDeletionFenceActive)`。
6. `AdmitSweep` 在 active 围栏下仍通过；`Gate` 健康检查仍通过。
7. 精确 `EndDeletionFence(id, epoch)` 后围栏清除，发布恢复。

结果：`-count=3` PASS 0.31s/0.41s/0.32s；focused race PASS 1.380s（placement
focused race 1.122s，authority `TestDeletionFence` race 3.051s）。

placement 负向：

- `TestPublicationAdmissionRunsInsideCommitPrepare`：admission 断言自己只在 fake
  Authority 的 prepare 内被调用；标量 mutation 与 `PublishBatch` 都被拒绝且 `Lookup`
  仍是 `ErrNotFound`，锁/容量 reservation 不泄漏。
- `TestGCPruneUsesSweepAdmissionUnderActiveDeletionFence`：普通 admission 恒拒、sweep
  admission 放行时，真实 `Store.GC` 删除 3 个副本并清掉孤儿 placement；普通 admission
  调用次数为 0。

受影响包：`cmd/server` PASS 53.874s；`fs/cluster/placement` PASS 10.780s；
`fs/cluster/files` PASS 120.209s；`fs/replica` PASS 17.448s；`fs/cluster/authority`
PASS 139.706s。`go test ./...` 全仓 exit 0，`go vet ./...` exit 0，纯 Go
`go build -trimpath -o bin/compactfs .` 成功（SHA-256 前缀 `95c22af539bd05b3`）。

## 四、明确未闭合

- 没有启动三进程 Meta/Data 的真实分区、leader 隔离或双主拒绝；本步只是单进程 Authority
  镜像与包级/进程内组合测试。
- `Store.GC` 仍未调用 begin/end，`--maintenance-gc` 仍拒绝启动；在线孤儿清除要等 W4/W5。
- 跨物理机、物理掉电、24h retention 与正式性能仍是外部 OPEN。

