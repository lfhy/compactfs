# HashiCorp target-state transfer inventory path isolation（2026-12-04）

`ExecuteHashiCorpTargetStateMigration` 之前只拒绝 source inventory 落入 source member tree、destination inventory 落入 destination member tree。交叉路径仍可通过：destination inventory 可以落进 source state，或 source inventory 可以落进 destination state；这会把 operator evidence 与 state tree 混用，并可能在发布阶段写入错误树。

现在四种关系都在读取 inventory 或 materialize 前检查：两个 inventory 各自不得位于 source 或 destination member tree。路径重叠返回 `ErrMigrationMismatch`，不会创建 inventory、destination 或 staging 内容。既有 no-replace inventory、per-member materialize、source reread、quarantine 和 rollback 语义不变。

测试使用真实临时 state trees 覆盖两种交叉路径，确认拒绝且无新文件；既有 materialize、idempotent retry、source drift 和 rollback quarantine 回归继续通过。范围是本机离线路径隔离，不是跨目录事务、跨物理机、WAL/native 转换或 serving 切换资格。
