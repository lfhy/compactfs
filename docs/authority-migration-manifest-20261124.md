# Authority 引擎迁移清单（`authority-migration.json`）

日期：2026-11-24。目标：在任何 Authority 目录改变共识引擎之前，先留下一个可审计、
不可覆盖的迁移清单；没有清单或清单与当前 cut 不符时，engine 门禁 fail closed。

## 实现

新增 `fs/cluster/authority/migration_manifest.go`：

- `authority-migration.json`：单 JSON、严格字段集（未知字段与重复键都拒绝）、
  精确 canonical 字节、0600、普通非符号链接、≤64 KiB。
- 内容：`format/format_version`、确定性 `migration_id`（32 hex）、`sequence`、
  `source` cut（engine/version、cluster、node、incarnation、epoch、
  last/committed/applied、head_hash）、`source_digest`（cut 的 canonical JSON
  SHA-256）、`destination`（engine/version）、`created_at`（UTC RFC3339）。
- `source.last==0` 时 `source.head_hash` 必须为空；只要 `source.last>0`，`head_hash`
  就必须是完整 64 位小写十六进制值。该形状约束先于 `source_digest` 和 `migration_id`
  校验，防止缺少 journal 前缀摘要的清单被重新计算 digest 后接受。
- `PlanAuthorityMigration(dir, destination, now)` 在目录锁下读取现有
  `authority-engine.json` 与只读 `authority.db` 状态，生成清单并以
  temp → file fsync → hard-link NOREPLACE → directory fsync 发布。
- 重复计划同一逻辑迁移是幂等的（忽略 `created_at`），任何 cut/目的引擎差异都是
  `ErrMigrationFork`。
- 门禁：marker 与请求引擎不同时，必须存在清单，且
  `清单.source == marker`、`清单.destination == 请求引擎`、数据库当前
  `Status.Consensus` 已指向目的引擎、数据库 cut 与 `清单.source` 完全一致、
  数据库带 `authority-migration-v1/applied` 迁移 stamp（格式/版本/migration_id/
  source_digest/destination 全部一致）。满足后才用 temp+rename+dir fsync 原子替换
  `authority-engine.json`。
- 数据库仍是源引擎状态时返回 `ErrMigrationPending`；marker/清单/cut/stamp 任何
  不一致返回 `ErrMigrationMismatch`；无清单返回 `ErrMigrationRequired`（包装
  `ErrEngineConflict`，旧调用方的分类不变）。

`ExecuteAuthorityMigration(source, destination, engine)` 要求清单已经发布，在 source
目录锁下复核 marker、数据库 cut 和 manifest，再把 `authority.db` 复制到 deterministic
兄弟 staging 目录；destination 的 `Status.Consensus` 和 `authority-migration-v1/applied`
stamp 在同一 bbolt transaction 写入，文件/目录 fsync 后以一次目录 rename 发布。source
目录和 weighted `raft/` 永不修改，重复调用只接受同一 migration identity；残留 staging
只在完整 cut/stamp 校验通过时恢复，半成品 fail closed。HashiCorp 的第一次
`StartHashiCorpRaft` 会在 destination 自建独立 `hashicorp/` store。

`RollbackAuthorityMigration(destination, quarantine)` 会在离线锁下复核 destination 的
manifest/cut/stamp，然后把整个 destination 原子移入新的 quarantine 目录，保留其所有
文件供审计；原 source 路径仍可直接用于回退。两个 API 都不自动复制 native
metadata/index/placement，部署必须把这些 domain 的停机复制和完整校验作为独立步骤。

## HashiCorp engine 的当前边界

`hashicorp-raft/v1` 现在已由 `fs/cluster/authority` 的 runtime 和
`cmd/server`/`cmd/auth` 的显式 cluster JSON 组装支持：目标 Authority 使用独立
`hashicorp/`（`raft.db`、`snapshots/`、identity 与 bootstrap marker）状态，并在
engine marker 发布前校验静态成员和 mutual-TLS。迁移清单因此可以记录
`hashicorp-raft/v1` 作为目的 engine；它仍然不会把 weighted `raft/` 状态当成
HashiCorp 状态，也不会自动生成 HashiCorp 的持久日志。

## executor 已覆盖的边界与 rollout 剩余步骤

1. 停写并停止目标目录上的所有 Authority/Meta/Auth 进程；确认无 bolt 写者。
2. 运行 `PlanAuthorityMigration` 记录源 cut 与目的引擎。
3. 由 operator 在停机窗口显式复制 native metadata/index/placement，并重新计算、核对
   cut 的 last/committed/applied/head_hash 与 cluster/node/incarnation/epoch。现有 runtime
   没有把 weighted `raft/` 自动转换成 HashiCorp `raft.db` 的隐式路径；第一次
   `StartHashiCorpRaft` 会在目的目录创建独立的 `hashicorp/` 状态。
4. 调用 `ExecuteAuthorityMigration(source, destination, engine)`。它在 source 锁下
   复核 marker/cut/manifest，将 `authority.db` 复制到 deterministic sibling staging，
   在同一 bbolt 事务写入目的 engine 与 `authority-migration-v1/applied` stamp，fsync
   后原子发布 destination；重复调用只接受相同 migration identity。
5. 用目的引擎打开 destination：门禁验证清单/stamp/cut 后原子替换 marker；open
   失败时运行 `RollbackAuthorityMigration` 把 destination 移入 quarantine，保留源
   数据库与旧 marker 以便回滚（回滚必须重新 Plan，不能复用旧清单跨 cut）。
6. 全量重放/读回验证后再删除源副本；任何一步失败都不能发布新 marker。

## 验证

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run 'TestAuthorityMigration|TestAuthorityEngineMigration' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1
```

真实 bbolt/目录测试覆盖：canonical/未知字段/重复键/符号链接/非 canonical 拒绝、
幂等重发、fork 拒绝、无清单/未转换/无 stamp/错 stamp/错 cut 拒绝、marker 原子切换、
切换后旧引擎拒绝、stale temp 清理与 link 后崩溃重试、8 个并发发布者全部成功且只有
一个有效清单。

## 边界

- 清单是审计与门禁记录，不是 executor，也不认证执行者；被攻陷的本地进程仍可伪造
  stamp（与伪造数据库同级的信任边界）。
- 一个目录只定义第一次迁移（`sequence=1`）。第二次引擎迁移需要新的 generation
  目录或后续版本显式扩展，本步不支持。
- 只读 bolt 检查要求目标目录离线；运行中的写者会让门禁超时失败关闭。
- 仍不覆盖物理掉电/torn write、跨主机目录、证书轮换或 HashiCorp 生产切换。
