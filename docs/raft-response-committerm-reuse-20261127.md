# Raft append response commit-term reuse（2026-11-27）

`utils/raft.Node.Handle` 先用 `responseLocked` 检查当前 committed tail 的 term，再
校验和持久化 Append。Append 成功且 `LeaderCommit` 没有推进本机 commit 时，原实现
在返回前再次调用 `responseLocked`，重复打开 WAL 读取同一个 `CommitTerm`。

现在只在 commit cut 发生变化时重新构造完整 response；commit 不变时复用入口
`termAtLocked` lookup 的 `CommitTerm`，只刷新本次处理可能改变的 role、leader、term、
commit 和 voting-ready 字段。Entry 追加、checksum、quorum、Sync、Apply 和 wire 字段
均保持原语义；任何 commit 推进仍走完整读回。若 lookup 返回错误，也保留原有
`responseLocked` 的零 `CommitTerm` 行为。

新增回归覆盖“追加但 commit 不变”仍返回正确 committed term，并保留原提交前缀冲突
拒绝路径。本步没有宣称端到端吞吐提升；pprof 仅用于证明重复读取候选，正式 A/B
仍需同矩阵、同同步边界的未采样运行。
