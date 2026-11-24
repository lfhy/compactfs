# Authority committed apply transaction

2026-11-24：weighted Raft 与 HashiCorp Raft 的应用 FSM 在共识日志已经持久提交后，原先先写一笔无 decision 的 Authority journal，再写 COMMIT，再写 Applied 状态。正常命令因此对 Authority bbolt 产生三次 writable transaction，其中前两次之间没有业务或远端等待，只是重复持久屏障。

`Authority.storeCommittedEntry` 现在把应用 entry、decision 和 `Last/Committed/Pending` 状态放进一次 bbolt transaction；随后 native `Apply` 成功后，再由 `applyEntryTx` 把 Applied/domain watermark（HashiCorp 路径还包括 raft FSM watermark）放进第二次 transaction。Raft WAL 的 quorum durable 边界没有改变，native Apply 仍在 Authority Applied 状态之前完成。

如果 native Apply 失败，第一笔 transaction 已留下 `Committed > Applied` 且 `Pending=true`。重启或重复 FSM replay 会发现相同 hash/decision，重新调用幂等 Apply，并在成功后推进 Applied；已有旧 pending journal 仍走兼容的 `storeEntry`/replay 分支。新测试通过 bbolt transaction ID 固定 fresh weighted 与 FSM 命令各使用两笔 writable transaction，并覆盖 native Apply 失败、重开和重放恢复。

这只减少一次本机 Authority bbolt fsync；Raft WAL、quorum RPC、JSON 编解码、native 数据库和 RF3 提交仍是独立成本。它不改变卷格式、command/snapshot 编码或跨节点确认边界，也不构成掉电、跨物理机或正式性能资格证据。

提交后的 disk4 隔离 smoke（`e04a3a2`，真实 3 Meta weighted + 3 RF3 Local Data、Gateway proxy、c=1、n=1000、256 B payload）报告保留在
`/srv/compactfs-xfs/disk4/cpfs-applytx-current-1k.json`，SHA-256 为
`95b199becd17ff59c3bb32fceb41b472105f8a1c7cf556f9c499b1bce940cbc0`。random_write/append/write 分别为
65.901/55.765/60.802 ops/s；与前两次同参数 current-only 诊断的均值 63.545/53.856/57.815 相比，观察到约
3.7%/3.5%/5.2% 提升。该比较只有单次后测、共享宿主 loopback，不能作为正式性能资格或因果隔离结论；正式 old/current 矩阵仍未闭合。

随后以同一 current source、同一 legacy source 做一次真正交替的 old/current 配对（1 轮、n=1000）。结果报告为
`/srv/compactfs-xfs/disk4/cpfs-applytx-formaldiag-059f4b6.json`，SHA-256 为
`8d72c4c7079b6a89118000884dcb3afcbccf7c980a2be35323c1d92cd8fe3c88`，verifier status=`pass`；current
random_write/append/write 为 77.739/66.034/71.907 ops/s，legacy 对应为 1894.851/1905.597/2457.512 ops/s。
与上一份同口径 1×1000 配对的 current 74.251/63.107/66.834 相比，current 侧观察到约
4.7%/4.6%/7.6% 提升。它只有一轮且规模为 1k，仍不是声明的 2×(1k,10k) 正式资格；legacy/current 的确认边界也不同，不能直接当作单一实现的绝对吞吐。
