# 普通文件 kind mode 直返筛选（2026-11-16）

候选在 FUSE 属性格式化的 `typeModePtr` 中为最常见的 `KindFile` 增加直返分支，目录、符号链接、设备、FIFO 和 socket 继续使用原 switch。候选不改变任何 `Entry` 字段、稳定 inode、权限或协议回复。

`export/fuse` focused/race 测试通过。真实 A/B 使用同一 `/data1`、100,000 空文件、raw/local/bbolt、关闭 kernel metadata cache、6 轮 fresh 挂载，每格两次遍历；报告为 [`/data1/cpfs-kindfile-ab-r6-20261116/report.json`](/data1/cpfs-kindfile-ab-r6-20261116/report.json)。`readdir` 配对中位 **+0.21%**（3/6），`readdir-stat` **+0.45%**（4/6），未形成稳定收益，候选已撤回。
