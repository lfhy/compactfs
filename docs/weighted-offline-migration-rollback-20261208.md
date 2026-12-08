# 真实 weighted 产品集群的离线 migration prepare/rollback 演练（2026-12-08）

基线：`main` `069aa324` 加本步测试（仅新增 opt-in 测试与文档，无生产代码、
wire、卷格式或确认边界变化）。

产品 ELF：`d2440ac36e85f77f92cc68c5daf3d960aad8b2bd7619cdd5925b3d375f7c7c0a`
（`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`）。

## 目的

五条优先线中的 Authority 生产切换缺少“真实 weighted 产品进程的 operator
drain + 多成员离线 prepare/rollback”证据。此前
`TestMetaFirstStartServingWeightedToHashiCorpProcesses` 的 source 是同进程
native helper，不是产品 `server meta`。本轮新增
`TestMetaWeightedOfflineMigrationPrepareRollbackProcess`，把 source 换成真实
产品 ELF 启动的三 Meta/三 RF3 Data weighted 集群。

## 实测步骤

环境：同宿主 loopback、隔离 `disk4`
（`/srv/compactfs-xfs/disk4/compactfs-weighted-offline-migration-2388115165`），
三 Meta `--consensus-engine weighted-raft`，三 Data `--sync-mode backend`。

1. `server init` 生成真实集群身份；启动三 Meta、三 Data，等待唯一 active
   ready leader（census `active_ready_leaders=[1]`）。
2. 经真实 direct RF3 客户端创建、写入、`fsync backend`、关闭
   `pre-cut.bin`（4 KiB），再读回并记录 committed cut。
3. Operator drain：先 SIGTERM 全部 Data，再 SIGTERM 全部 Meta；等待端口释放。
   没有测试 helper 的进程内 Authority 参与。
4. 逐成员调用产品 planner `PlanAuthorityMigrationTo(weighted → hashicorp/v1)`
   发布 source manifest（这是 rollout coordinator 使用的同一导出规划入口，
   不是 executor）。
5. 逐成员运行产品 ELF
   `server migration-authority prepare --source … --destination … --destination-engine hashicorp-raft --destination-version 1`。
   断言：
   - `mode=authority-directory-staging`、`wal_converted=false`；
   - manifest destination 为 hashicorp/v1，`migration_id` 与 manifest 一致，
     `manifest_sha256` 可重算；
   - destination 只有 `authority.db` 与 `authority-migration.json`，
     不存在 `raft/` 或 `raft.db`；
   - `ValidatePreparedAuthorityMigration` 重新读取双方并得到同一
     migration ID/source digest。
6. 逐成员运行产品 ELF
   `server migration-authority rollback --destination … --quarantine …`。
   断言 quarantine 成功、`manifest_sha256` 与 prepare 相同、destination 消失、
   quarantine 保留 `authority.db`。
7. 负向：对同一 destination 重跑 rollback 必须失败，quarantine 条目数量不变。
8. 源不变量：每个成员 `authority.db` 在 prepare/rollback 前后 SHA-256 相同。
9. 从原 source 根重启同一 weighted 集群（三 Meta + 三 Data），等待 leader，
   读回 `pre-cut.bin` 且 cut 不回退。

## 结果

- 正常：PASS 2.73s；`cut_before=11`、`cut_after=15`、`prepared_and_quarantined=3`。
- `-count=3`：PASS 7.919s。
- focused race（`CGO_ENABLED=1`，测试进程；产品 ELF 仍纯 Go）：PASS 3.944s。
- 重复 rollback 的三个成员均在读取前 fail closed（destination 已不存在），
  没有创建第二个 quarantine。

## 结论与边界

已闭合（scoped）：

- 真实产品 weighted 三 Meta + 三 RF3 Data 的 graceful operator drain；
- 三个成员各自的真实产品 CLI `migration-authority prepare` 与 `rollback`；
- prepared destination 无 HashiCorp WAL、manifest/digest 绑定、负向重复
  rollback、source 字节不变、回滚后 weighted 重启读回。

仍 OPEN：

- source 迁移计划的生成走导出 planner，而不是产品 `migration-rollout step`
  的 live fence/Stop/Begin 链；
- 尚未把 prepared destination 交给真实三进程 HashiCorp 消费（需要 target
  manifest、conversion receipt、seed inventory/restore bundle 或等价
  materialization）；
- 真实生产 operator drain（外部 supervisor）、跨物理机、物理掉电与正式性能。

