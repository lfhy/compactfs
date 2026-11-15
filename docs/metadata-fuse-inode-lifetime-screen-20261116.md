# FUSE inode 生命周期筛选（2026-11-16）

本轮验证是否把 go-fuse `RememberInodes` 打开，减少重复目录遍历中的 inode/child 回收和重新登记。候选只改变 bridge 的 inode 保留策略，未改变 compactfs 的 lookup 引用、FORGET、属性租约、权限或同步边界。

使用同一主线二进制构建的两个隔离版本，在 `/data1` 建立 100,000 个空文件的 fresh bbolt/raw/local 卷，执行三轮交错的 `readdir` 和 `readdir-stat`，每项 100,000 个目录项，所有样本错误、队列和 raw pending 均为零。基线为 `/tmp/compactfs-create-open-final-20261116`（SHA-256 `ce49cb210cf42b49c8df2ac437d67ffa01cd8ba877f8b8322b9dc4e18a840282`），候选为同一源码只设置 `MountOptions.RememberInodes=true` 的 `/tmp/compactfs-remember-cand-bin-20261116`（SHA-256 `c8dd440833f5054b17b07b0361a25798c7e0d48e1959b869db9122b3d2f1fdbb`）。原始结果保留在 `/data1/cpfs-remember-ab-r3-20261116/report.json`。

三轮配对中，`readdir` 中位变化为 **−0.90%**，`readdir-stat` 中位变化为 **−0.16%**；后者单轮虽有 +6.00% 离群值，另外两轮为 −0.16% 和 −2.22%。候选没有稳定端到端收益，因此未进入主线。保留 go-fuse 默认 inode 生命周期，避免用无限保留掩盖 lookup 引用回收或提高长期内存占用。

这组结果继续支持现有归因：首次大目录填充的主要成本在 READDIRPLUS 请求粒度、bridge child/identity 登记和 lookup 引用记账；单纯延长 inode 生命周期不能达到 XFS。后续若要继续优化，应优先做协议级批量登记并保留完整 FORGET/替换竞态回归。
