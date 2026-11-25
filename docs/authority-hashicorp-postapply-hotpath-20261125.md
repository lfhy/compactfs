# HashiCorp Authority post-apply hot path

2026-11-25 的 HashiCorp Authority 写路径优化把已持久化的应用 journal hash
放进 `RaftApplyResult`。FSM 在同一 serialized apply 中已经完成 native Apply、
Authority bbolt applied-prefix/watermark 更新并返回 sequence、Raft index/term；
提议者现在校验这些字段和 `HeadHash`，不再在每次成功 proposal 后重新调用
`Authority.Status()` 并对 `authority.db` 执行一次只读事务。

这只删除重复的本地状态锁、map copy 和 bbolt read transaction。`VerifyLeader`、
term-bound `ProposeInTerm`、quorum durable commit、native Apply、FSM watermark
和调用方的确认边界全部保留。FSM 返回的 hash 来自已校验的 command 或已持久的
watermark；不匹配仍 poison Authority 并返回 `ErrIndeterminate`，因此优化不能
把一个不同 payload 的提交当成成功。

回归覆盖普通 Authority 包、FSM duplicate/index-reuse 和 HashiCorp 集群路径；
该步没有独立端到端 benchmark，不能宣称吞吐或延迟资格。逐操作 quorum/Raft、
native Sync 和 RF3/backend 确认仍是已知主成本。
