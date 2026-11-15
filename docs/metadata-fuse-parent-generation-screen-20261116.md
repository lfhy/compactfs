# FUSE parent generation 快路径筛选（2026-11-16）

在已有 child 的 `RegisterLookupExistingByName` 路径中，尝试用父 inode 的 `changeCounter` 代替第二次 `children.get(name)` 哈希查找。候选在第一次采样和有序 parent/child 加锁之间记录父代数；任何同目录并发 dentry 变化都会让它回退完整登记，因此不改变替换和 FORGET 语义。

候选通过 go-fuse 普通/race 测试及 compactfs 相关测试，但三轮 100,000 项 fresh FUSE 对照未通过端到端门槛。报告为 `/data1/cpfs-entrygen-ab-r3-20261116/report.json`：`readdir` 配对变化为 **−9.89%、+29.03%、−11.67%**，中位 **−9.89%**；`readdir-stat` 为 **−2.90%、−7.20%、+4.12%**，中位 **−2.90%**。父代数会被同目录的其他 dentry 修改推进，导致并发 READDIRPLUS 更频繁回退，省下的哈希查找不足以抵消额外代数判断和完整登记成本。

候选未进入主线；当前保留精确的第二次 dentry 指针检查，配合已采用的 inode `nodeEntry` 指针缓存。后续协议级优化需要减少请求/登记本身，不能用宽泛的目录代数替代精确 dentry 验证。
