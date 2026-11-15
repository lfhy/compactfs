# FUSE 元数据后续候选筛选

2026-11-15 在 `/data1/cpfs-known-parent-bench-20261115/baseline-volume` 上对 `0482428` 基线做了三组独立候选筛选。所有挂载均为 fresh、raw、4 MiB、local worker、metadata backup 关闭，目录项校验无错误，测试卷未与生产 `/cpfs` 共享。

直接登记已有 child 的候选让 raw 先取得一次父 child，再由 bridge 在一次 parent/child 锁内重查 dentry 并直接增加 lookup 引用；它保留替换竞态回退、NodeID、hardlink 和 FORGET 语义。6 对首遍结果为 `readdir` 239,791→239,412 项/s（−0.16%），`readdir-stat` 301,404→310,292（+2.95%）；重复遍历 6 对为 +2.28%/+0.15%。收益不稳定，未采用。

预格式化 `EntryOut` 的候选让属性页已填充时跳过 bridge 的重复属性归一化，但保留稳定 inode、UID/GID 选项、timeout 和 identity/FORGET 契约。6 对 fresh 结果为 `readdir` 268,071→266,249（−0.68%），`readdir-stat` 337,672→333,988（−1.09%），未采用。

独占本地挂载的父目录属性 snapshot 候选用 epoch/CAS 缓存 create 所需的 mode/UID/GID，任何通用属性 mutation 后回源；setgid、权限刷新、取消和 race 回归通过。fresh 10,000 项测试中 create P1/P16 为 −1.5%/+0.3%，unlink 为 +0.3%/+0.8%，rename 为 −0.8%/−2.8%，profile 中 `createAttributes`/`GetAttr` 不到 1%，未采用。

这些结果继续指向逐项 FUSE bridge identity/lookup 登记和 bbolt 提交/page spill，而不是一次额外属性查询。原始 JSON/profile 保留在 `/data1/cpfs-known-parent-bench-20261115/` 和 `/data1/cpfs-namespace-mutation-637611d-createattrs-profile/`；本报告不宣称达到 XFS。
