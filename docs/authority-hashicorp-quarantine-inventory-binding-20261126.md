# HashiCorp quarantine retry inventory binding

`RollbackHashiCorpTargetStateMigration` 处理 partial quarantine 重试时，现在把已加载的 destination inventory
传入内部 quarantine helper。对 destination 已不存在、quarantine 成员目录已存在的情况，仍会先做完整只读
inspection，再比较 `HashiCorpTargetStateRecord` 的 identity、raft store、bootstrap、snapshot 和组合摘要；任一
变化都 fail closed。公开 `QuarantineHashiCorpTargetState` 没有 inventory 参数，保留原有 identity-only 离线 API
语义，供没有 published inventory 的调用者使用。

新增回归先移动一个成员、篡改其 `raft.db`、确认 rollback 拒绝，再恢复原字节并完成可重试 quarantine。该修复只收紧
本地 rollback retry 的 digest 绑定；成员目录发布仍逐目录、无跨目录原子事务，外部再次篡改需下一次 rollback 才会被
重新发现，也不提供 WAL/native 转换、跨物理机或掉电保证。
