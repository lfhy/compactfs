# Authority committed apply transaction

2026-11-24：weighted Raft 与 HashiCorp Raft 的应用 FSM 在共识日志已经持久提交后，原先先写一笔无 decision 的 Authority journal，再写 COMMIT，再写 Applied 状态。正常命令因此对 Authority bbolt 产生三次 writable transaction，其中前两次之间没有业务或远端等待，只是重复持久屏障。

`Authority.storeCommittedEntry` 现在把应用 entry、decision 和 `Last/Committed/Pending` 状态放进一次 bbolt transaction；随后 native `Apply` 成功后，再由 `applyEntryTx` 把 Applied/domain watermark（HashiCorp 路径还包括 raft FSM watermark）放进第二次 transaction。Raft WAL 的 quorum durable 边界没有改变，native Apply 仍在 Authority Applied 状态之前完成。

如果 native Apply 失败，第一笔 transaction 已留下 `Committed > Applied` 且 `Pending=true`。重启或重复 FSM replay 会发现相同 hash/decision，重新调用幂等 Apply，并在成功后推进 Applied；已有旧 pending journal 仍走兼容的 `storeEntry`/replay 分支。新测试通过 bbolt transaction ID 固定 fresh weighted 与 FSM 命令各使用两笔 writable transaction，并覆盖 native Apply 失败、重开和重放恢复。

这只减少一次本机 Authority bbolt fsync；Raft WAL、quorum RPC、JSON 编解码、native 数据库和 RF3 提交仍是独立成本。它不改变卷格式、command/snapshot 编码或跨节点确认边界，也不构成掉电、跨物理机或正式性能资格证据。
