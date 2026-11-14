# READDIRPLUS 已解析父节点快路径（2026-11-15）

`rawFileSystem` 处理 READDIRPLUS 时，目录句柄已经由 bridge 解析出父 inode。候选把这个已解析的 `*Node` 用于权威 `Node.Lookup`，再让 go-fuse bridge 只完成 child 登记、lookup 引用、超时处理和 FORGET 所需的身份表更新，避免每个目录项再次执行 `nodeID` 查找和 `NodeLookuper` 分派。若底层不是 compactfs `Node` 或登记失败，仍回退原 bridge.Lookup；负查找继续沿 bridge 的 NegativeTimeout 规则。

同一 100,000 文件卷、raw/4MiB/local worker、fresh remount、每次两遍完整校验的 8 个交错样本中，候选中位 `readdir` 为 304,208 项/s，基线为 296,814（+2.49%）；`readdir-stat` 为 293,161 对 284,474（+3.05%）。所有遍历均返回完整且唯一的项目，FUSE metadata 请求计数不变；普通、race 的 export/fuse 和 vendored go-fuse 测试通过。结果低于此前 5% 的强采用门槛，但方向稳定、路径只减少重复 bridge 工作，因此先保留为小步优化，不能声称达到 XFS。

属性仍由每个 `Node.Lookup` 在当前 Access 边界取得，目录页不复用陈旧属性；bridge 仍独占 child/NodeID/lookup 引用和 FORGET。父 inode 只在其打开目录句柄存续期间使用，非 Node bridge 自动回退，不改变远端、同步或缓存租约语义。完整 XFS 目标仍未完成，页级属性批量化因实测回退没有采用。
