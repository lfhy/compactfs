# 已启动 HashiCorp 目标必须拒绝离线 rollback（2026-12-08）

基线：`main` `93521ca5` 加本步测试。只新增测试与文档，不改生产代码、wire、
卷格式或 Sync 边界。

## 目的

`RollbackAuthorityMigration` 只能 quarantine 仍然停留在 source cut 的 prepared
destination。此前负向证据主要覆盖 started marker/文件级篡改；本轮补上“目标已真正
启动 HashiCorp Raft 并提交 post-cut 业务写之后再 rollback”的真实库级回归。

## 测试

`fs/cluster/authority/migration_executor_test.go` 新增
`TestRollbackAuthorityMigrationRejectsStartedHashiCorpDestination`：

1. 用既有 fixture 构造带稳定历史的 source，规划并执行 weighted/paired →
   HashiCorp 的 prepared destination。
2. 以真实 `Open` + `StartHashiCorpRaft` 启动单节点目标，等待 `Active`。
3. 通过 `Commit` 写入 post-cut entry，断言 sequence == `manifest.Source.Applied+1`。
4. `Close` 后确认 destination 下真实存在 HashiCorp engine marker、`raft.db`
   （`hashicorpStoreFileName`）与 bootstrap 文件。
5. 调用 `RollbackAuthorityMigration(destination, quarantine)`，必须返回
   `ErrMigrationMismatch`。
6. 断言 quarantine 不存在（失败路径没有创建或移动任何目录），destination 的
   `authority.db` 仍在。

## 结果

- focused PASS 1.43s
- `-count=3` PASS 4.600s
- focused race PASS 2.786s

失败语义来自现有 `validateMigrationDestination`：目标数据库已不再停留在
`manifest.Source` cut，rollback 在 `os.Rename` 之前 fail closed。

## 边界

这是同一宿主、单节点、库级 executor 证据；它证明“已启动目标不能回滚”的负向
语义和多成员 CLI 演练中的单成员输入，但不是跨机、掉电或完整生产回滚演练。

