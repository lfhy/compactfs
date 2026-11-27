# Weighted Raft apply range prefetch

2026-11-28 在 `utils/raft` 的 committed replay/apply 路径增加了有界 raw WAL range
prefetch。`applyCommitted` 现在按现有 `MaxBatchEntries` 与 `MaxBatchBytes` 从一次
bbolt `View` 复制连续 raw entry，再逐条执行原来的 JSON、index、语义和 checksum
校验以及 native `Apply`。每条 callback 仍按原顺序运行，`applyMu` 仍覆盖 callback，
snapshot/restore 或 commit frontier 变化会丢弃旧预取并重新取连续切片。
只有一个待应用 entry 或 `MaxBatchEntries==1` 时保留原单条读取路径，避免为没有可
合并的工作增加 raw copy。

预取只减少重复的 bbolt read transaction 和 key lookup；它没有合并 native Apply、
没有改变 WAL/Entry 格式、quorum、Sync、commit/applied 发布、错误 fail-closed 或
snapshot 边界。若切片中后续 index 缺失或损坏，已验证的前缀仍按旧顺序 Apply，随后
报告同一 fatal 错误。raw 数据受现有 batch 上限约束，不构成无界内存缓存。

新增 `TestWeightedRaftFollowerApplyPrefetchKeepsOrderedPrefix` 先隔离一个 follower，
让多数派提交 11 条命令，再恢复网络，验证 follower 的 catch-up callback 顺序连续且
每条只应用一次。现有 WAL 损坏、snapshot、取消和 Apply 失败测试继续覆盖 fail-closed
边界。

本步尚未取得端到端吞吐资格。受限 benchmark 在当前工作树以
`-benchtime=1000x -count=3` 测量 256-byte payload：逐条 cold cycle9 约
6.30 us/entry，九条约 56.7 us；raw range9 约 52.7 us/九条，约少 7% 的本地
read/decode 墙钟和更少的事务开销。这只覆盖 WAL read/decode，不包含网络、quorum、
native Apply 或 fsync，不能外推为产品吞吐。此前旧 apply profile 中
`applyCommitted -> entryOptionalLocked` 累计约 10.9%；正式收益仍需当前 HEAD 的
受控 A/B 和完整验收。
