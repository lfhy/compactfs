# Raft 冲突回退保留 snapshot 边界

已修复 weighted follower 的 term-conflict 扫描越过 committed snapshot 的边界：冲突提示停在snapshot后的首个日志位置 `S+1`。旧源码实际触发16次HTTP响应的固定重发；修复普通/race各6次响应后追赶、完整状态比对和冷重开通过。[机器记录](raft-snapshot-conflict-floor-20261203.json)绑定源码、ELF、全部原始日志及失败构造。

生产仅修改 [Handle](../utils/raft/protocol.go) 的一行循环条件及注释，新增 [真实HTTP回归](../utils/raft/snapshot_floor_test.go)。没有新增分布式接口、配置、wire/WAL/卷/snapshot版本或Sync变化；共识仍为原固定成员weighted Raft，严格多数持久ACK、本机Apply与原Lease/Fencing/RF3/Close均保持。FUSE/Afero/NBD沿原core/服务路径，无导出参数变化；HashiCorp分支不变。

## 触发和修复

合法旧follower持有 `snapshot(S,T1)` 和未提交的同term旧尾。多数派先形成更高term替代尾，再经一次真实选举，新leader从已有替代尾末端开始探测，遇到旧尾term冲突。原循环把ConflictIndex降到已committed的S，leader随后请求Prev=S−1；follower返回floor提示S+1，原leader仅接受更低提示，合法单大command批次可固定重发而不追赶。

测试用原配置入口设MaxEntryBytes=2048、MaxBatchBytes=64、MaxBatchEntries=64，command含160重复字节及标签，合法但超过批次字节限而独占。零数据noop仍可能合批，不能把本测试说成每RPC固定一条。常规小payload宽批次可能偶然避开这条路径；本步没有证明它导致clean3989普通吞吐差距。

新条件在 `ConflictIndex>1` 后核对 `ConflictIndex-1>S`，保证不会从S+1降到S，避免减法下溢且S=0原行为不变。它只调整拒绝响应的hint，不生成成功ACK、提高match/voting或提前commit。committed冲突、身份/term/原文校验、持久化与后续完整Append成功条件保持。

## 实测和失败保留

基线为干净 `ce941a06a48a21944b006d8cb27c8682cb86cafc`。完整有效输入为1,636个基线Go/module文件加新增test，共1,637；只有一个生产文件改变，其余1,635基线输入不变。focused old/fixed/race使用同一最终test，main五门禁前后核对全部1,637输入。

单Go测试进程内三个真实HTTP/独立bbolt Node，隔离由既有Call map返回错误；不是三个产品进程或真实iptables网络分区。snapshot创建后先正常Close/Open恢复验证，再CompactWAL；多数派替代尾与下一次选举均走真实API。没有人工设置term/next/match或伪造ACK。hooks仅原样记录请求响应，并在16响应预算后禁止继续发送；失败也走原Node.Close/httptest回收。

| 最终v4 | 编译exit | 测试exit | 整个测试进程秒 | 实际结果 |
| --- | ---: | ---: | ---: | --- |
| 原生产源码 | 0 | 1 | 1.047637 | 16次真实响应后仍重复Prev=S−1，目标明确FAIL |
| 修复普通 | 0 | 0 | 1.348026 | 6响应后追赶、完整比对、冷开通过 |
| 修复race | 0 | 0 | 2.750039 | 6响应后追赶、完整比对、冷开通过 |

实际选举允许额外noop，普通与race的S/term可不同；测试绑定各自真实已提交cut，不把进程运行秒数或HTTP数换算吞吐。旧未提交payload在所有FSM均未Apply，原committed prefix保持，所有节点最终收敛。Node.Close等待worker/Apply；既有httptest清理三listener和空闲连接，runner实际wait ELF退出，未另做独立端口回绑审计。

保留未执行v1草稿、首次CompactWAL正确拒绝未恢复snapshot的实际fixture失败，以及v3硬编码最终index被额外noop打破的旧/race失败；v3普通成功不能单独证明旧/新修复。v4仅修正测试生命周期和实际cut捕获，生产门禁未放松，原测试未删除。

## 主树验证和范围

以下在短disk2 TMPDIR执行，正常CGO=0/GOWORK=off，race为CGO=1；affected及race显式count=1，full按Go正常缓存规则。全部输入在每条命令前后保持一致。

| 命令 | exit | 秒 |
| --- | ---: | ---: |
| `go test -count=1 ./utils/raft ./fs/cluster/authority ./cmd/...` | 0 | 92.524398 |
| `go test -race -count=1 ./utils/raft ./fs/cluster/authority` | 0 | 148.688571 |
| `go test ./...` | 0 | 114.650179 |
| `go vet ./...` | 0 | 1.659501 |
| `go build -trimpath -o bin/compactfs .` | 0 | 4.163999 |

构建ELF的实际VCS为父提交ce941a06、modified=true，绑定本步精确源码；它是提交前QA构建，不冒充最终clean提交的性能二进制。module info与SHA在机器记录保留。

无性能基准、吞吐改进或跨机/掉电结论。修过的follower可帮助旧leader，仅升级leader不能修旧follower的hint；其他原因令next已低于新snapshot的forward-hint恢复仍OPEN，不能宣称全部below-snapshot问题已闭合。正式旧/新差距、HashiCorp真实initdone/全成员转换证明/持久release intent/部分授权重试/fenced rollback、在线RAID重建写入及最终验收仍OPEN。全部数据仅自有disk2隔离目录，不触碰/data1、用户服务或engine2；本步也不追认上一trace的外层预检PASS。
