# MigrationRollout optional source-capture path（2026-12-05）

修复 state8 transition 配置预检把 `HashiCorpSourceCapturePath` 当成必填路径的问题。未启用 v11 source-capture 时该字段保持空值并继续使用已有 image/receipt/first-start 绑定；启用时仍按绝对路径、受保护路径和 state digest 规则校验。

这保持旧 state8 和 v11 两种配置边界，不改变持久格式、source fence、Raft、Sync 或 serving 语义。单测覆盖空 capture path 的合法配置；真实 disk2 三成员 coordinator 已越过 prepared/Start/target readback，随后在既有 release_pending recovery/activation 夹具处失败，该失败保留，不记为 PASS。
