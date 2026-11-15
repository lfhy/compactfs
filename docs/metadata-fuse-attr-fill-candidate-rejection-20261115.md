# FUSE 属性填充候选筛选（2026-11-15）

候选在 READDIRPLUS 已取得完整 `meta.Entry` 后增加指针版 `fillAttrPtr`/`fillEntryView`，试图避免默认权限视图下的一次值复制，并把权限分支移到 helper 外。它没有改变属性值、TTL、child 登记、lookup 引用或 FORGET。

普通及 race 的 `export/fuse`、`fs/core`、`fs/meta` 测试均通过，但严格 6 轮 fresh FUSE/XFS A/B 报告 `/data1/cpfs-attrfill-ab-r6-20261115/report.json` 显示：`readdir` 配对中位 **−0.57%（2/6）**，`readdir-stat` **+0.15%（4/6）**；所有错误、队列和 raw pending 均为零。3 轮初测的正值没有复现，候选未进入主线。

保留现有值语义和已合入的默认权限快路径；属性指针化不足以抵消 FUSE bridge/identity 注册成本。
