# Weighted Raft：显式多命令持久批提交

新增 [Node.ProposeBatchInTerm](../utils/raft/batch.go)，把调用方已经准备好的有界opaque命令组写入一次默认同步bbolt事务。真实三节点HTTP回归中3条命令的本机Tx.ID仅增加1；精确逐条落盘负控增加3并实际失败。成功仍等待整组quorum与全部本机有序Apply。**Authority生产写入仍为单命令；本步未证明文件写吞吐改善。** [机器记录](weighted-durable-batch-20261127.json)绑定源码、命令、失败与结果。

## 接口与确认边界

```go
indices, err := node.ProposeBatchInTerm(ctx, expectedTerm, commands)
```

expectedTerm必须非零且仍为当前leader任期；只有VotingReady、`last==Commit==applied`、无其他pending时准入，否则ErrNotReady且无indices。组非空、数量≤MaxBatchEntries、逐条≤MaxEntryBytes、总payload≤MaxBatchBytes；不新增配置、不收集调用者或设置linger。现有Propose/ProposeInTerm/Proof接口保留，普通single pending保持原直接复制路径。

[proposal owner](../utils/raft/pending.go)复制输入并分配连续indices。现有Append Entries数组只在余量足够时携带整个组；落后peer先追durable prefix，再发完整组。每个Call得到独立Data；只有精确node/config/term/发送range/MatchIndex的成功响应可用，且VotingReady正权重voter才计票。整组远端持久ACK加潜在self权重够票后，同一默认同步事务写全部原Entry和hard Commit；事务成功才发布self/match/Last/Commit，再逐条Apply。事务数1不等于一次物理fsync syscall，也不代表3倍吞吐。

准入前取消不分配indices；准入后错误返回整个allocated范围和ErrIndeterminate。原term取消在归还proposal gate前保留整个未提交尾，再由原提交/读屏障流程解决；换term/Close/fatal不覆盖新leader历史，不自动重放未知结果。调用方不能并发修改初始复制中的输入；初始复制后Node与每次Call各自拥有bytes，方法返回的indices由调用方拥有。

Apply是已提交日志的有序prefix；中间失败使节点fail closed，后续条目不得越过applied水位。该API不提供业务事务的全有或全无/回滚。Authority的sequence/hash、prepare和WAL-only/native Apply仍沿原路径；后续接线须明确虚拟状态与跨域Fence→mapping顺序，不能直接重复持锁Stage或读旧RAM批量准入。

## 真实回归与保留的失败

两个新测试文件保留全部661份既有测试原字节，覆盖真实HTTP/独立bbolt WAL的ACK扣留、提交前/后RAM发布边界、owned input/transport克隆、8类错误ACK、learner不计票、整组取消与下一组index、count/byte精确边界、落后peer分段追prefix、有序Apply阻塞/中间失败、term/Close/两种snapshot退休及混合旧单条WAL+snapshot+batch tail+CompactWAL后的两次重开。原Entry校验、wire/配置hash、bucket/marker、snapshot和卷格式均未改，没有新增格式迁移；未另行宣称旧发布binary的跨版本运行资格。

Linux强杀测试在一个子进程内运行三个真实HTTP节点，三份WAL独立；SIGKILL该子进程分别发生在本机事务前、事务后RAM发布前、成功ACK后。父进程校验退出信号、实际durable follower ACK和重开/重放。这是本机进程崩溃证据，不能称三台物理机或掉电。

精确负控一只把组落盘拆成逐Entry同步事务，实际Tx.ID `5→8`、delta3导致失败，恢复delta1通过；负控二只对新batch跳过exact MatchIndex检查，partial-tail错误ACK实际推进Last/Commit至4，被回归捕获，恢复通过。复审先补齐badACK已经被同peer worker消费的因果同步，使用既有worker release/下一Call入口，没有sleep或新生产hook。初版仅看到hook信号的PASS不被升级为该项最终覆盖。

首次新增snapshot fixture在真实restore前请求CompactWAL，被既有verified-proof门禁拒绝；修复fixture恢复顺序后通过，生产门禁保持。原失败日志保留。root初次把native的sha256sum文本digest与JSON文件digest直接比较也触发assert FAIL；逐项证明两个dict完全相同后只读收口，源码未变化。两类原件都不改写为PASS。

## 验证、环境与剩余工作

源码基于 `d8ed1e9`；当前1384份Go/module，含717份production Go、4份module输入与663份tests，canonical JSON map `e5a7ddf6…fef273`。native文本清单digest `71bc4ab8…c0b29`采用另一序列化，不能互换。早期raft+authority普通/race为46.276/61.993s，输入快照范围为raft+module32项；最新ACK同步补强后raft普通/race25.494/30.256s绑定完整1384项。Authority依赖的production源保持相同；主树随后完成受影响包、全量、vet和纯Go构建，精确结果见JSON。

真实weighted普通/race产品9.976/35.885s、HashiCorp普通/race17.598/29.841s全PASS、非SKIP；owned进程/端口/mount/network收口通过。它们覆盖原single-command Authority生产链，新API的业务接线仍未完成。普通CGO0/GOWORKoff，raceCGO1，Go1.26.0、module最低1.25.0；测试数据、cache与TMP仅disk4，不写/data1、不停止用户服务，总记录远低于1M。本步没有端到端性能A/B。

FUSE/Afero/NBD、core/option、CLI/TOML和HashiCorp引擎没有新增batch接线或配置。下一步完成受限域的真实Authority cohort planner与生产调用，再测实际命令聚合、durable确认和当前HEAD A/B。整体性能差距、通用groupcommit、正式旧新/百万当前资格、完整rollout、全局退役、在线RAID与跨物理机/掉电验收继续OPEN；见[验收](multiwriter-acceptance-matrix.md)。
