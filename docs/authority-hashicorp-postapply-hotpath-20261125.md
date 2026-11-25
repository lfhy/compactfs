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
该步没有独立 HashiCorp 端到端 benchmark，不能宣称 HashiCorp 吞吐或延迟资格。
为检查默认产品路径没有回归，使用 `disk4` 隔离目录对提交前
`a5e90ac` 与提交后 `ddc1f5f` 各跑一次相同的 33 阶段 weighted smoke（pprof
监听开启、0 失败、owned 进程清零）。摘要文件分别为
`/srv/compactfs-xfs/disk4/cpfs-hotspot-smoke-20261125-summary.json` 和
`/srv/compactfs-xfs/disk4/cpfs-hotspot-smoke-post-20261125-summary.json`，其
SHA-256 为 `e207158de4177fbe5bdaf157d186ceec82d4b385aff0e9dde692ac585eff64da`
与 `e67f9f0cd2c0ef468c32c4e52533cfcfb348067eafdb03cfcf9be7dfb79e7cb9`。

| weighted smoke stage | before wall | after wall | after/before |
| --- | ---: | ---: | ---: |
| `smoke-randomwrite-c2` | 11.980 s | 11.980 s | 1.000 |
| `smoke-write-c1` | 15.034 s | 14.984 s | 0.997 |
| `smoke-append-c1` | 13.782 s | 13.882 s | 1.007 |

这些结果只说明默认 weighted 路径无可辨识回归，不能把 weighted smoke 的差异
归因于 HashiCorp 优化。逐操作 quorum/Raft、native Sync 和 RF3/backend 确认
仍是已知主成本。
