# ACK 丢失后跨 snapshot 的复制恢复

已修复 weighted leader 在成功ACK丢失后忽略follower的新snapshot floor、重复探测已压缩前缀的问题。最终旧源码16次真实HTTP响应仍未取得锚点ACK；修复后2次交换取得原严格成功ACK，并由leader+目标follower组成多数派完成新写。[机器记录](raft-snapshot-forward-floor-20261203.json)保留完整来源、命令、失败与SHA。

生产仅改 [replicatePeer](../utils/raft/protocol.go) 的搜索进度；[测试harness](../utils/raft/raft_test.go)新增Open前可选Config callback，[新回归](../utils/raft/snapshot_forward_floor_test.go)覆盖合法历史和4坏提示控制。已有constructor传nil，原配置默认值不变。没有新分布式接口、wire/WAL/卷/snapshot格式、Sync或导出参数变化；FUSE/Afero/NBD和Meta/Auth仍走原core/weighted路径，HashiCorp分支不变。

## 搜索和确认边界

真实合法历史中，leader靠另一voter提交S；目标已收到完整日志及LeaderCommit并Apply，但其post-Handle ACK被丢弃，leader.next仍低。目标随后真实CreateSnapshot→Close/Open restore→CompactWAL。旧leader会反复在snapshot前探测：旧候选next还受本次entries数量影响，不能正确消费更高floor提示。

现在在Call前固定requestNext=Prev+1。原身份/config/term校验后，只有H>requestNext、H−1不超过当前durable Commit/last且response.Commit覆盖，才将next移到H；不取pending上界。owner-local forwardFloor限制后续回退，普通候选从固定requestNext严格减小；候选无法进展或穿过floor时退场。raw hint等于requestNext时仍可执行普通严格回退，不能说所有相等提示都立即退出。飞行期间next已有新进展则旧失败不覆盖它。

Hint只决定下一次探测点，绝不提供match/voting/pending ACK/commit或native Apply事实；仍须真实Prev/term与原exact ACK。原success分支与follower Handle逐字未变，后者保留[先前term-conflict floor修复](raft-snapshot-conflict-floor-20261203.md)。这是每owner搜索进度，不是全局限流、TTL、缓存quorum或新的分布式一致性机制。

## 实际证据

基线干净 `2760f668d935971b5316e2b0f5b306cc234e288f`；1,637基线Go/module输入，改变一个生产文件和一个既有test helper，新增一个test，共1,638有效输入。最终old/fixed只在protocol.go不同，normal/race输入完全一致，主树每条门禁前后全量SHA核对。

三个真实HTTP/独立bbolt Node位于同一Go测试进程；现有Call map实施隔离，hook在真实Handle持久化后丢ACK。测试Config在Open前固定Election/RPC为2s，harness MaxBatchEntries=3；这是测试配置，不是产品默认变更。不是三产品进程或iptables跨网络隔离。

| 最终v4 | 编译exit | 测试exit | 整个测试进程秒 | 结果 |
| --- | ---: | ---: | ---: | --- |
| 旧源码、同一最终正例 | 0 | 1 | 2.778840 | 16次响应无真实anchor成功，目标此前已经AppliedS |
| 修复targeted普通 | 0 | 0 | 13.842900 | 新正例2交换、4负控及原相关回归通过 |
| 修复targeted race | 0 | 0 | 14.341915 | 相同输入/选择全部通过 |

新正例停住真实anchor响应，检查ACK到达前只有next改变，match/voting/Commit/Applied均不变。释放后隔离另一voter，仅leader+目标的真实HTTP取得新command quorum/Apply，随后三FSM完整相等、目标冷开恢复snapshot+新尾。正例各mode真实join三Node并实际回绑/关闭三HTTP端口；已有测试cleanup处理负控节点。进程运行秒数和RPC数量不是吞吐、ACK壁钟或跨机资格。

4坏提示控制在真实HTTP响应后显式改response，属于故障fixture：超过durable Commit、MaxUint各1响应退出；index1无进展和虚假floor后anchor拒绝各2响应退出，match/voting/commit/native内容及term保持。没有把坏hint当共识证据。targeted同时保留原冲突/分区、第一floor、InstallSnapshot非ACK、handoff/Close、pending取消/错误ACK/native Apply及term fence测试。飞行中next防倒退分支经源码审查及既有pending生命周期回归，本步没有单独构造该分支的真实历史反例。

v1观察用了启动后timer字段修改，审查后按原executed INPUTS SHA精确重建源码归档并明确标注；原old/fixed日志、INPUTS和ELF不改，不能作为最终race资格。v2改为启动前30s election后，在原8s选主helper超时，实际fixture失败保留；最终2s固定Config不改生产门禁。v3已复现正确旧循环，v4补负控后重跑同一完整输入。root整合后agent生成summary的原BASE不变断言中止，仅为状态bookkeeping，最终freeze明确主树已按三文件声明整合为dirty；不是新Go/test失败。

## 主树门禁和剩余项

正常CGO=0/GOWORK=off，race=1/off，TMPDIR为短disk2隔离目录；affected/race显式count=1，full依Go正常缓存规则。每条命令前后均核对全部1,638输入。

| 命令 | exit | 秒 |
| --- | ---: | ---: |
| `go test -count=1 ./utils/raft ./fs/cluster/authority ./cmd/...` | 0 | 97.082458 |
| `go test -race -count=1 ./utils/raft ./fs/cluster/authority` | 0 | 148.531783 |
| `go test ./...` | 0 | 114.849341 |
| `go vet ./...` | 0 | 1.760288 |
| `go build -trimpath -o bin/compactfs .` | 0 | 4.562982 |

QA ELF为父提交2760f668、modified=true，精确源码/module/SHA均绑定；不冒充最终clean提交的性能二进制。此步没有性能矩阵，普通/formal旧新吞吐差距仍OPEN。HashiCorp真实产品initdone/全成员转换/release intent/部分授权重试/fenced rollback、RAID在线重建写入、跨物理机与掉电和最终验收仍未完成。所有数据仅自有disk2；不触碰/data1、用户服务或engine2，也不追认上一trace外层预检PASS。
