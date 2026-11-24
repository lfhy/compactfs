# Native domain migration bundle

`cmd/cluster` 现在提供 operator-owned 的离线 native bundle：
`PlanNativeMigration`、`ExecuteNativeMigration` 和 `RollbackNativeMigration`。
它只接收已停止服务的 `namespace.db`、`placement.db` 或 `writerlease` 等普通文件，
不导入业务数据库实现，也不把文件复制结果冒充 Authority/FSM 快照。

计划阶段对每个源文件取得 `utils.LockState`，拒绝活跃 owner、符号链接和非普通文件，
记录文件 SHA-256、大小、权限、目标相对路径和 operator 提供的 Authority cut 摘要。
清单使用严格 canonical JSON、固定版本、重复键/未知字段/尾随数据拒绝，并要求
`Last==Committed==Applied` 的稳定水位以及 `Last/head_hash` 形状与 Authority 清单一致。
组合流程应调用 `PlanNativeMigrationFromAuthority`：它只读加载 Authority 目录中已发布的
canonical `authority-migration.json`，逐字段比较 source cut、`SourceDigest` 和 destination
engine，再生成 native manifest。底层 `PlanNativeMigration` 仍保留给已经独立完成该校验的调用方，
不能把仅有 64 位十六进制形状的 `AuthorityDigest` 当作真实绑定。
Authority 清单本身由公开的 `authority.PlanAuthorityMigrationTo` 规划；该入口固定当前
engine version 并复用 stable-cut 门禁，外部调用方不需要接触内部 consensus 类型。
执行阶段重新取得源锁，在确定性 sibling
staging 目录中逐文件写入、fsync、校验摘要，再同步目录并以一次 rename 发布；已有目标只有
在 migration ID、清单和全部文件摘要相同时才幂等接受。目标中的额外文件或 symlink 会拒绝。

回滚只适用于尚未服务客户端的 target：先校验完整目标，再把整个目录原子移到新 quarantine，
同步父目录，最后把清单 phase 写为 `rollback_closed`。调用方仍必须提供旧/新进程 fence 和
“target 未接受应用写入”的外部证据；bundle 本身不能证明 Authority cut、业务逻辑快照或跨主机隔离。

这是停机部署工具 API，不自动接入 Meta/Auth 启动，也不修改卷格式。相关测试覆盖活跃锁、symlink、
路径穿越、篡改源、非 canonical 清单、逐文件校验、幂等执行和 quarantine phase。
