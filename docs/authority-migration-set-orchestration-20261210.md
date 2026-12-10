# 多成员离线 Authority 迁移集合编排（2026-12-10）

范围：同宿主 Linux、真实产品 ELF、三个独立停机的 Authority 源目录。本文只记录离线
目录集合的 prepare/rollback 编排与进程中断恢复；不是跨目录事务、跨机、物理掉电、
HashiCorp 目标 serving 或正式性能资格。

## 命令与输入

新增产品命令：

```bash
compactfs server migration-authority-set prepare  -c <config> --set <set.json>
compactfs server migration-authority-set rollback -c <config> --set <set.json>
```

`set.json` 是严格的版本化 JSON（未知字段、尾随 JSON、符号链接文件均拒绝）：

```json
{
  "format": "compactfs-authority-migration-set",
  "format_version": 1,
  "destination": {"engine": "hashicorp-raft", "engine_version": 1},
  "members": [
    {"id": "meta-1", "source": "source/meta-1/authority",
     "destination": "destination/meta-1/authority", "quarantine": "quarantine/meta-1"}
  ]
}
```

相对路径按 set 文件所在目录解析；每个成员仍必须预先拥有自己已发布的
`authority-migration.json`，本命令不会生成或改写迁移计划。成员 ID、三组路径、
源/目标/隔离目录之间必须互不重叠；目标 engine/version 必须一致且可播放。

## 语义

- `prepare`：已存在且通过 `ValidatePreparedAuthorityMigration` 的 destination
  被采纳为 `adopted`；不存在 destination 的成员通过既有
  `ExecuteAuthorityMigration` 发布，并再次校验后才计入结果。
- 进程在成员之间或成员复制中被 SIGKILL 时，已完成 destination 是持久 receipt；
  下一次同一 set 会采纳它，只补齐剩余成员。被中断成员的确定性 staging residue
  不会被盲目消费，必须先用产品 `server migration-authority recover-staging` 显式
  归档。
- 全部成员完成后，集合校验所有准备/回滚 manifest 共享同一
  cluster/incarnation/epoch、`last=committed=applied`、head hash、源 engine 与
  目标 engine；Authority NodeID 必须互不相同。任一不一致返回
  `ErrMigrationMismatch`，已发布的独立 destination 保留现场，不做自动回滚。
- `rollback`：destination 存在则执行既有单目录 quarantine rename；destination
  已不存在但 quarantine 通过 `ValidateQuarantinedAuthorityMigration` 时采纳为
  `already-quarantined`。两者同时存在、两者都不存在或 quarantine 无效均 fail
  closed。这样成员之间的 rollback 中断可安全重入，而单成员 `migration-authority
  rollback` 仍然拒绝第二次移动。
- 集合 digest 覆盖标准化后的 set（含所有绝对路径与排序后的成员），不是跨目录
  consensus receipt。

## 真实进程证据

产品 ELF：

```text
83c72bab8af49830225c90584564936ee1baf32def78243665ae85f879c45484
```

`TestMetaMigrationAuthoritySetPrepareInterruptProcess` 在真实产品进程上：

1. 创建三个真实 Authority 数据库（不同 NodeID、同一稳定空 cut），分别规划到
   `hashicorp-raft/v1`；
2. 将第二个源 `authority.db` 扩到 `151,027,712` 字节，源在 disk4、destination
   在 disk2，避免同盘 copy offload 隐藏复制窗口；
3. 启动真实 `server migration-authority-set prepare`，观察到第二成员 staging
   临时文件后 SIGKILL；保留运行停在 `8,814,592` 字节，`-count=3` 三轮分别停在
   `5,799,936`、`1,376,256`、`6,193,152` 字节；
4. 第一成员 destination 已发布，第二成员 destination 不存在，第三成员未触碰；
   staging archive 分别保留 `8,814,592` 字节（保留轮）和重复轮对应 residue；
5. 盲目重跑 set prepare 失败且 staging 字节不变；产品 `recover-staging` 归档
   该成员 residue 后，同一 set 重跑得到 `meta-1=adopted`、`meta-2=prepared`、
   `meta-3=prepared`；
6. set rollback 三个成员全部 `rolled-back`，重复 set rollback 三个成员全部
   `already-quarantined` 且 quarantine 字节不变；三个源 `authority.db` 的
   SHA-256 在所有阶段均不变。

保留轮 PASS `1.72s`（package `1.783s`），`-count=3` PASS `5.917s`。证据根：

```text
/srv/compactfs-xfs/disk4/compactfs-migration-set-source-2609934795
/srv/compactfs-xfs/disk2/compactfs-migration-set-destination-967853039
```

`fs/cluster/authority` 单元覆盖 prepare/adopt/rollback/repeat、混合 cut 拒绝、
路径重叠/重复 ID/未知字段/尾随 JSON/符号链接拒绝、staging 恢复后重入；
`cmd/server` 覆盖严格 CLI 和 prepare/rollback JSON。

## 边界与仍 OPEN

- 三个源是独立真实 Authority 数据库，不是一次三成员 Raft 集群的同步 quiesce；
  同宿主、真实产品进程与 SIGKILL，但不替代跨机或掉电。
- 集合发布不是跨目录原子事务；成员之间允许部分完成，靠 destination/quarantine
  receipt 和显式恢复重入。
- 不启动 HashiCorp 目标、不发布 serving、不改变默认 `weighted-raft`；生产默认
  切换、K8s/operator、HSM/KMS、远程审计、跨机、物理掉电、24h 与正式性能仍
  OPEN。
- 真实三成员 weighted 产品集群的 stop→per-member→set prepare/adopt→set
  rollback/repeat→weighted restart 读回链路已在
  [weighted-migration-set-lifecycle-20261210.md](weighted-migration-set-lifecycle-20261210.md)
  完成同宿主 scoped 验证；per-member 单命令兼容性保留。
