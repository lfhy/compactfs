# 无 coherence cache 的回复检查筛选（2026-11-16）

候选在 `metadataCache == nil` 时绕过 READDIRPLUS 每项的 nil receiver `validReply` 调用，独占缓存路径仍执行完整 epoch 检查。候选只减少一个空调用，不改变回复、属性租约或一致性边界。

focused/race 测试通过。真实 A/B 使用同一 `/data1`、100,000 空文件、raw/local/bbolt、关闭 kernel metadata cache、6 轮 fresh 挂载，每格两次遍历；报告为 [`/data1/cpfs-nilreply-ab-r6-20261116/report.json`](/data1/cpfs-nilreply-ab-r6-20261116/report.json)。`readdir` 配对中位 **+2.35%**（4/6），但 `readdir-stat` **−0.18%**（2/6），方向不一致，候选已撤回。
