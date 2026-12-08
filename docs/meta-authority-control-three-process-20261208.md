# 三进程 Authority control-only 精确 End（2026-12-08）

## 结论

`cpfs server meta --authority-control-only` 现在有真实三进程证据，并且补上了产品
`started-rollback-end` 所需的 owner-drain `Begin` 语义：

- 三个真实产品 Meta 进程组成 HashiCorp Authority，通过 authenticated
  `authority.migration.fence.begin` 提交一条 durable fence + 精确 held token；
- 等三个成员都**应用**了这条 hold 后，全部停止；
- 每个停止的 Authority 根逐字节复制到独立的 control 根，原根保持不动；
- 三个 control-only 进程从复制根启动，在同一组地址上重新选主；
- 唯一 ready leader 拒绝 `namespace.get`，返回原 fence/operation；
- `authority.migration.operation.begin` 在没有 Files/owner generation 时返回
  durable 精确 hold，而不是伪造 drain session；
- 异 token 的 Begin 被拒绝；
- exact-token End 释放 hold，重复 End 被拒绝；
- 原 stopped 根的树摘要在整个控制面生命周期前后不变。

## 关键实现

`cmd/server/meta_authority_control.go` 在 control-only 的 RPC 分派中拦截
`authority.migration.operation.begin`：

1. 只允许 admin 角色；
2. 严格解码 `MigrationOperationBeginRequest`；
3. 读取 `authority.MigrationFence()`，要求已有 `OperationToken`；
4. `MigrationOperationForFence` 读回同一条 durable operation；
5. migration ID 与 token 必须逐字节一致，否则 `CodeConflict`；
6. 用 `ValidateMigrationOperationBeginResult` 验证返回信封；
7. 返回既有 operation，不创建 generation、Quiesce proof 或 writer lease。

End 仍走既有 security boundary：registry 无 operation → 未发布 Files →
Authority inactive 的 exact durable fallback。`files` 回调保持 nil。

## 为什么必须复制根

在 target 根上直接启动 control-only 会打开 HashiCorp Raft 并写入
`hashicorp` term/log 状态，从而改变该根的 state inventory digest。产品
started-rollback 的 target-proof 与 quarantine 需要比较停止时的 digest，因此：

1. 停止 target；
2. 在原根上做 target-proof / inventory；
3. 复制停止根到显式保留的 control 根；
4. 只从复制根启动 control-only；
5. quarantine 原根；
6. 对 control 根执行 End。

本测试按该顺序验证了 1–2（摘要）→3（复制等 digest）→4–6（End），但尚未
驱动真实 `started-rollback-target-proof`/`quarantine`/`end` CLI 与
`closed` checkpoint。

## 实测

环境：`/srv/compactfs-xfs/disk4` 隔离目录，真实产品 ELF
`bin/compactfs`（纯 Go trimpath 构建），三 Meta + 三 Data 进程，HashiCorp
mTLS，loopback。命令：

```bash
COMPACTFS_META_CONTROL_ONLY_PROCESS=1 \
CPFS_META_CONTROL_ONLY_BINARY=$PWD/bin/compactfs \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run '^TestMetaAuthorityControlOnlyThreeProcess$' -count=1 -v
```

结果：

```text
TestMetaAuthorityControlOnlyThreeProcess PASS 3.24s
target leader term=2 cut=6
control leader term=3 cut=6
TestMetaAuthorityControlOnlyServesExactFencedEnd PASS 2.94s
focused -race PASS 4.31s
```

一次早期失败（control-1/2 以 `requires a durable migration fence` 退出）暴露了
真实边界：leader 的提交确认只证明 quorum commit，不证明 follower 已 apply。
测试随后在停止 target 前要求**每个**成员通过 authenticated status 报告同一
operation；这是生产 target-stop 的前置条件，不是测试参数。该失败记录保留在
本节，不以后续 PASS 覆盖。

## 边界

已覆盖（同一宿主、真实进程/真实 mTLS Raft）：

- 三节点 control-only 选主与 ready 门禁；
- 复制根与 stopped 原根的逐字节等价；
- serving 方法拒绝；
- exact hold 的 Begin/End 与异 token/重复 End 负向；
- 原根 inventory 不被控制面改写。

未覆盖，不得外推：

- 真实 target-stop RPC → stopped marker → `started-rollback-target-proof` →
  `started-rollback-quarantine` → `started-rollback-end` → `closed` 的产品
  CLI 全链；
- ~~控制根 manifest 的产品化~~（`server migration-rollout started-rollback-control` 已实现：canonical/no-replace、逐字节复制与 digest 复验；尚未与三进程 control cluster/End 联合演练）；
- 跨物理机、物理掉电、正式性能；
- 目标停止后再次启动 serving 的恢复流程。

下一步：把复制根与三端点 control runtime 做成版本化产品输入，接入
`started-rollback-end`，再跑完整 CLI 生命周期与 `closed` checkpoint。

