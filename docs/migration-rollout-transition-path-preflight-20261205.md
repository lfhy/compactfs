# MigrationRollout transition artifact path preflight（2026-12-05）

修复 state8 配置预检把 serving release plan 与其固定的 `.complete` 文件误判为非法父子重叠。两者是同一 release protocol 的成对输出，必须允许；activation intent、whole proof、其他输出之间的别名或父子重叠仍在外部命令前拒绝。

这只修正本地配置门禁和现有 artifact 布局，不改变卷格式、Raft、Sync、serving 授权或跨目录事务。验证覆盖允许固定 plan/complete 对和既有 `plan-complete-output-overlap`（把其他输出放到 `.complete` 路径）拒绝。
