# 独占缓存回复 epoch 无锁检查筛选（2026-11-16）

候选为 `exclusiveMetadataCache.validReply` 增加原子 epoch/active 镜像，让 READDIRPLUS 每项的租约检查绕过 mutex；begin/end 仍在原 mutex 内推进 epoch、处理 fence 和发布顺序，候选没有改变 TTL、失效或一致性边界。

focused `export/fuse` 与 race 测试通过。短窗使用同一 `/data1`、100,000 空文件、raw/local/bbolt、独占 kernel metadata cache、6 轮 fresh 挂载，每格两次遍历；报告为 [`/data1/cpfs-reply-epoch-ab-r6-20261116/report.json`](/data1/cpfs-reply-epoch-ab-r6-20261116/report.json)。`readdir-stat` 配对中位 **+0.71%**、5/6 胜，`readdir` 仅作控制项。为排除短窗噪声，百万项热 `readdir-stat` 三轮报告为 [`/data1/cpfs-reply-epoch-long-ab-r3-20261116/report.json`](/data1/cpfs-reply-epoch-long-ab-r3-20261116/report.json)，配对中位 **+0.42%**，其中一轮出现离群值。

基线为 [`/data1/cpfs-final-20261116-post.bin`](/data1/cpfs-final-20261116-post.bin)，候选为 [`/data1/cpfs-reply-epoch-candidate-20261116.bin`](/data1/cpfs-reply-epoch-candidate-20261116.bin)。长窗收益低于采用门槛，候选已撤回，生产继续使用 mutex 检查；该方向没有证明足以缩小 FUSE/VFS 属性路径差距。
