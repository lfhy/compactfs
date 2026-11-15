# FUSE 已有 child 登记顺序筛选（2026-11-16）

候选把 READDIRPLUS 的可用属性页路径改为先调用 `Node.newChildState`，再把已存在的 child 交给 `RegisterLookupExisting`。这样可省掉 `RegisterLookupExistingByName` 的一次父 `children` 预探测；bridge 仍在有序 parent/child 锁组内复核 dentry、identity、lookup 引用和 FORGET。

候选普通/race 测试通过。第一组六轮 fresh 100,000 项 FUSE 对照 `/data1/cpfs-reorder-ab-r6-20261116/report.json` 中，`readdir-stat` 配对变化为 `+15.39%、+3.42%、+7.04%、+1.49%、+0.09%、+3.10%`，中位 **+3.26%**；但 `readdir` 控制项为 `−3.31%、+23.59%、+9.73%、−24.71%、+11.49%、+2.97%`，波动很大。

为排除单批主机噪声又完成第二组六轮 `/data1/cpfs-reorder-ab-r6c-20261116/report.json`。`readdir-stat` 变化为 `+2.14%、−0.17%、+1.06%、−0.00%、−0.45%、+3.01%`，中位 **+0.53%（3/6 胜）**；`readdir` 中位 **+6.00%（6/6）**，但它不经过候选分支，属于控制窗口波动。两组结果不能支持稳定端到端收益，候选未进入主线；当前保留已有 child 的精确 by-name 复核和已采用的 `nodeEntry` 指针缓存。
