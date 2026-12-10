# 三成员真实 weighted 集群的集合迁移演练（2026-12-10）

范围：同宿主 Linux loopback、真实产品 ELF、三 Meta weighted Raft + 三 RF3 Data。
测试先执行既有 per-member prepare/rollback，再在同一批停止的 Meta 根上执行
`server migration-authority-set prepare|rollback`。本文证明集合执行器可消费真实产品
Authority 根；它不是跨目录事务，也不是 HashiCorp serving 切换、跨机或掉电资格。

## 产品输入

测试从当前源码构建纯 Go 产品 ELF：

```text
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
sha256 8930670614da6be517c0f612883149596842d7eab210560bf087704ffef289c5
```

`TestMetaWeightedOfflineMigrationPrepareRollbackProcess` 执行：

1. 产品 `server init` 生成身份，启动真实三 Meta（`--consensus-engine
   weighted-raft`）和三 Data（RF3、`--sync-mode backend`）；
2. direct 客户端写入并读回 4 KiB `pre-cut.bin`，记录 committed cut；
3. 先 SIGTERM 全部 Data，再 SIGTERM 全部 Meta，并等待六个端口释放；
4. 逐成员为真实 stopped `authority` 目录规划 `weighted-raft/v1 →
   hashicorp-raft/v1`，完成原有 per-member prepare/rollback 和重复 rollback；
5. 对同一三个源生成严格 `compactfs-authority-migration-set` v1 JSON，三个成员使用
   独立的新 destination 与 quarantine；
6. 运行真实产品 `server migration-authority-set prepare --set …`，再运行同一命令
   验证 `adopted`，随后运行两次 `server migration-authority-set rollback --set …`；
7. 从原 source 根重启同一 weighted 三 Meta/三 Data 集群，逐字节读回
   `pre-cut.bin`，并确认 cut 未回退。

## 断言

- 首次 set prepare 三名成员均为 `prepared`；三个 destination 各自包含
  `authority.db` 与 `authority-migration.json`，不包含 `raft/` 或 `raft.db`；
- 每名 member 的 manifest SHA-256 可从返回 manifest 重算，独立
  `ValidatePreparedAuthorityMigration` 得到相同 migration ID/source digest；
- 三名成员共享 cluster/incarnation/epoch、Last/Committed/Applied 和 head hash，
  但 Authority NodeID 两两不同；
- 同一 set 再次 prepare 时三名成员均为 `adopted`，set digest 不变，destination
  逐文件字节哈希不变；
- 首次 set rollback 三名成员均为 `rolled-back`，destination 消失，quarantine
  保留数据库；第二次 set rollback 三名成员均为 `already-quarantined`，set digest
  不变，quarantine 逐文件字节哈希不变；
- 在进入两次 prepare/rollback 之前与全部离线动作结束后，对每个 Meta 状态根做
  逐文件 SHA-256 快照，仅排除操作员已规划的 `authority/authority-migration.json`。
  `authority.db`、`authority-engine.json`、weighted Raft DB、`namespace.db`、
  `placement.db` 和 lock 文件均不变；
- 重启后 weighted leader 读回原文件，cut 从 12 推进到 16，没有回退。

## 实测结果

| 运行 | 结果 | 耗时 | 证据根（disk4） |
| --- | --- | ---: | --- |
| normal | PASS | 2.86s | `compactfs-weighted-offline-migration-837354820` |
| `-count=3` | 3/3 PASS | 9.302s | `...-3202500508`、`...-3527403800`、`...-422229616` |
| focused `-race` | PASS | 3.748s | `...-1058761083` |

保留 normal run 的 cut 为 `before=12 → after=16`，set digest
`86fe6226e185aaafdc7c61264931231b69d766ce3d395ce23a9bf5a81a1fff61`。
Race 插桩仅作用于测试父进程；真实产品子进程仍是上述纯 Go ELF。

## 边界

- 集合发布仍是成员间可部分完成的独立单目录操作，不是跨目录原子事务。中断恢复靠
  destination/quarantine receipt 和显式 staging 归档。
- 本轮源是真实产品三成员 weighted 集群的停止根，但全部运行在同一宿主 loopback；
  不证明跨物理机、物理掉电、网络分区或外部 supervisor。
- 没有启动 HashiCorp 目标、没有完成 native/WAL conversion、没有 serving cutover；
  生产默认仍是 `weighted-raft`。
- K8s/operator、HSM/KMS、远程审计、24h、外部 operator 与正式性能仍 OPEN。

