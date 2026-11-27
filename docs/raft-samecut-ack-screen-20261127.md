# Weighted Raft same-cut ACK 候选：NOT_ADOPTED

本候选未采纳；主树已经恢复 `956d48f5faae6bbe2684235f345afe7a32fc4f2e` 的 H queued-kick liveness 修复。首次恢复后 1379 个 Go/module 输入逐字回到 H。随后回退文档全量门禁真实暴露两项 TLS fixture FAIL，已由独立提交 `a71f409` 修复；现有 1381 输入含该修复的两个新增测试，720 个生产输入仍与 H 逐字一致。见[TLS 修复](hashicorp-tls-rejection-fixtures-20261127.md)。本报告分别绑定原 FAIL、修复门禁与本次文档提交门禁。
K 的局部去重、正确性门禁与真实产品 PASS 保留各自范围；首轮审计 PASS 不是性能 PASS。
三对实际诊断未观察到整体收益，不能把局部少一次 Append 当作提速，也不能把本轮样本当作稳定生产回退或仅归因于 skip。

候选仅改 `utils/raft/protocol.go`：完整成功且 VotingReady ACK、即将 idle 时记录发送的 term/matched/LeaderCommit 三标量，退出仅在当前有效 same cut 下消费 wanted。
新 term/tail/pending/Commit、坏 ACK、unready、pending 未成 quorum 仍保留 H 交接；旧 ACK 不作新 ReadID、lease 或 quorum proof。public API、wire/卷格式、Sync、Apply、quorum、RF3 不变。
新增 293 行/4 个 top-level 测试；659 份基线测试中 658 份逐字不改，只适配 H 健康 peer 同 cut 精确 +1→0，故障 peer 仍精确 +1，原版与新测试均保留。

| 精准负对照 | 真实 ordinary Call | package / wrapper 秒 | exit |
| --- | --- | ---: | ---: |
| 原 956 生产逻辑 | b/c 各 before 1→after 2，同 cut 冗余 +1 | 0.301 / 1.101200 | 1 |
| 仅禁用 Commit 比较 | peer c before 1→after 1，应为 2，新 commit 通知丢失 | 0.317 / 1.102090 | 1 |

修后同 cut 为 0 冗余 actual Call；run 仍停驻的新 proposal 具有远端 WAL 与本机 test-RAM Apply。Commit-only 回归保持 tail 不变并验证 follower 真实 Apply；ordinary/later-ReadID unready 均保留 repair。
最终定向 normal package/wrapper 10.155/10.912474s，race 11.425/13.267571s，均 exit 0、1380 输入前后不变；两负控、恢复原件及独立无 blocker 复审均保留。

候选根门禁 affected/full/race9/vet/build 为 47.322327/45.826982/64.228489/1.246312/3.553655s，全 exit 0；54 包 ok、43 cached。
产品 pure/race build 1.196824/7.848623s；weighted 普通/实际 race 14.269431/37.983215s，Hashi 普通/实际 race 16.693921/26.583214s，全 exit 0、source stable、四 case cleanup true。
它们是单宿主真实 weighted 多进程 snapshot/relay 与 Hashi kernel-netns 门禁；不作为跨物理机或掉电资格。

固定矩阵为 3 对，顺序 base1/candidate1/base2/candidate2/base3/candidate3；每 case 各 400 次 c1/c8、256B 新文件写，仍 CreateData+WriteAt+Sync(true)+Close、raw/RF3。
真实拓扑为三 Meta 权重 1/1/1、优先级 100/80/60，三 Data、一个 Auth、一个 Gateway；GOMAXPROCS=2、GOGC=200，保留页缓存与宿主既有负载，原 SyncInterval/显式 native Sync 不变。

| 指标 | baseline 三次 ops/s | candidate 三次 ops/s | 各侧中位变化 | 配对变化中位 | 正向对 |
| --- | --- | --- | ---: | ---: | ---: |
| c1 | 107.535 / 110.254 / 107.217 | 108.256 / 104.761 / 104.500 | −2.579625% | −2.534113% | 1/3 |
| c8 | 136.826 / 136.635 / 136.803 | 136.006 / 127.094 / 126.853 | −7.097067% | −6.982837% | 0/3 |

速率来自实际 write stage 的 worker 总区间，不以整个 case 的启动/清理 wall 作分母；中位与配对中位分别计算，不混用。
c8 三对分别 −0.599301%/−6.982837%/−7.273232%；三样本无置信区间或因果隔离，不构成稳定回退证明。本诊断没有预声明性能采纳门槛，NOT_ADOPTED 是根对该候选的明确工程决定。
六 case 各一次、全部 exit 0，12 次 before/after guards 通过；完成审计只执行一次，PASS 1560 checks/940 refs、0 issues，无重跑或改门槛。
4800 measured 写 0 失败，156 次完整采样回读；另 5184 setup-only records，总 9984 records，不能把 setup 算进 measured，也不能称全 4800 回读。
六 case 最终 RF3 共 28800 个物理路径，三 Data 路径/字节 SHA 相关一致；coverage/receipt 两个 false 保持，不声称逐次 ACK 持久回执或完整映射覆盖。
每 case owned PID/starttime/进程组、声明端口残留为空，无工作根 mount 引用；源码/SDK/producer/逐 variant ELF 前后绑定通过。

候选根/产品为 1380 all / 720 production、map `6ba9890564d563add77b2a3084be2845c5db0e922a7e16aa68b45466a9079e3b`；生产补丁 SHA `1912a4bb9acbf24f65ea9592a6c3a8ca20e85182a9ebfc4eff44313755420e97`。
AB 两侧各 1379 all / 720 production，保留 659 原测试；与根差异为新增 K 测试和 H 适配两条测试路径，不能称完整输入 map 相同。
AB baseline ELF `4c6bd42e5578f38f2672c7ce387a521d322870d283c7725993427ce73b88ad4a`；candidate `4a0a6b8cfe6416119563125801cd5e00eedcf19df26970bcd4f8ff1f5f17e4a4`，candidate 与真实产品 pure ELF 逐字相同，根 build ELF 独立绑定。
冻结审计器历史 placement/namespace format 字样只是旧标签，实际行为由 K 单文件补丁/producer/SDK/source bindings 界定，不能解释成落地了 native 事务优化。

H 之前 c8 −3.313% 只是选点动机，本轮也未隔离调度/I/O 方差与 same-cut 合并影响。局部证明有用，整体吞吐不佳，不能用任何一方覆盖另一方。
主树 production/旧 H 测试/指南已恢复到 H，新测试已移入私有备份；K/source/freeze/两负控/全部 QA、产品与 AB 原件不改不删，原 DRAFT 亦保留。
后续 owned Meta fsync/fdatasync 与调度诊断只是计划，本稿不声称已有结果；长期性能差距和既有 Multi-Writer OPEN 项继续保留。

测试使用 `GOWORK=off`，normal `CGO_ENABLED=0`、race 为 1，短 TMPDIR `/srv/compactfs-xfs/disk4/t.PwcyZy`；本任务数据只在 disk4 自有隔离目录，不写 `/data1`。
局部 HTTP/bbolt 使用 RAM test Apply；RF3 产品、成本诊断、完整跨机/掉电/正式旧新资格分别有界，不能相互冒充。
候选来源、局部证明、实测与拒绝记录见[机器报告](raft-samecut-ack-screen-20261127.json)；原私有草稿、冻结证据和首审保持原件。提交前恢复门禁另行绑定，不把候选门禁当恢复后门禁。

主树原始恢复 witness 只证明当时 H/1379 输入；本次最终提交还保留 `a71f409` 的 TLS 测试修复，不能把该时点说成当前 1379 输入。原回退 full FAIL 不改为 PASS，原候选 QA/首审也不替代恢复后门禁。

本次文档提交前 gate：affected/full/vet/pure build 为 20.174024/2.002028/0.500422/1.251534s，均 exit 0；1381 输入/c14d7e…7723 前后不变。该 PASS 在原 full FAIL 和独立 TLS 修复之后，未改写原件；T 的完整相关 race 另见修复报告。
