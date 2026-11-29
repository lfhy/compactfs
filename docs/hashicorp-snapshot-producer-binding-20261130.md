# HashiCorp 跨成员快照 producer 身份修复（2026-11-30）

迁移 target manifest v1 要求每成员 PeerNodeID 唯一，但旧 adapter 的快照检查要求 producer.PeerNodeID 等于接收方本地 peer。真实三进程 follower 落后、leader 创建快照后，InstallSnapshot 因 peer mismatch 失败，尚未进入 native Restore；此前 startup seed 正例没有覆盖这条运行时路径。

新增 [`hashicorpraft.Options.SnapshotPeerNodeIDs`](../utils/hashicorpraft/node.go)，可选完整 static NodeID→PeerNodeID 映射。Open 在发布 identity 前验证它精确覆盖 Members、本地项匹配本地 peer、值非空且 node!=peer，并防御复制映射与成员切片。nil 保留原共享 peer 规则；非 nil 空表/不完整表明确拒绝。

[`Authority.StartHashiCorpRaft`](../fs/cluster/authority/hashicorp_authority.go) 只从同一次读取、完整验证的 target manifest 与 Authority migration manifest 中构造该表，在 validating snapshot store/bootstrap 预检之前交给 adapter；无 manifest 时仍用原规则，没有把 PeerNodeID 改成共享值来绕过 manifest。应用引擎 identity 和 bootstrap marker 的本地 NodeID/PeerNodeID 仍逐项精确校验。

[`callbackFSM.validateSnapshot`](../utils/hashicorpraft/fsm.go) 用已知 producer NodeID 找到其精确 peer，拒绝未知 producer/错 peer；engine/format/cluster/incarnation/epoch/group/generation/static configuration digest 继续精确匹配。NodeID/peer 是 producer provenance，不是新的签名证明；成员认证继续由原 mTLS/static-group transport 完成。旧 leader 的合法快照可由新 leader 转发，不能要求 producer 等当前连接发送者。v2 envelope、manifest、磁盘 marker/目录布局和 Sync/quorum 均不改。

## 实测

隔离目录 `/srv/compactfs-xfs/disk4/cpfs-snapshot-producer-peer-20261130.njn3Dn`。旧源码搭配同三进程测试真实退出 1，`logs/old-runtime.log` 保留精确 producer/receiver peer mismatch。首版修复追平但 Restore 计数断言错误的 FAIL、以及冷重开暴露独立 WAL-gap 故障的 FAIL 均保留，未删默认测试。

组合已完成独立 WAL 修复 `d04a8222` 后，默认完整三进程 mTLS 测试 normal/race 均退出 0：停止落后 follower、leader 追加并创建快照；让 follower 在 Start 返回后才恢复入站，观察实际 domain Restore 增量、追平；停止重开该接收方并继续追加至7，核 identity/bootstrap 原字节不变。原命令 wall 时间约3.039/8.337秒。独立机制与真实 TLS InstallSnapshot 拒绝测试覆盖未知 producer、已知 producer 错 peer 和 foreign group；必须在 native 回调/快照发布前拒绝，随后 quorum 仍可继续。

受影响包 normal/race 与默认真实进程 normal/race 均实际退出0，完整原件见 `producer-complete-receipt.json`。主树逐项核对全部1449个Go/build输入一致，因此复用同源码的包/race证据；另实跑全仓test、vet、纯Go trimpath构建，全部退出0，记录在 `main-integration/qa-results.json`（SHA256 `4e69f4bc176383dd42932a49e246aa8df5220b6b7f0338780822f42cd21059d0`）。gofmt、空白和新增本地链接检查通过；独立源码审核无 blocker。输入清单复核首轮脚本遗漏嵌套 go.mod/go.sum 的失败已记录为 `precommit-input-check-v1.json`；修正过滤后完整集合/字节一致，无源码或测试重跑。普通 CGO_ENABLED=0，race=1，GOWORK=off，所有数据/TMPDIR 仅 disk4，无 /data1/用户服务操作。

这是使用测试 domain 状态机的同宿主 loopback 三进程证据，不是跨物理机、掉电或吞吐资格。Auth native snapshot 的完整生产接线/组合、operator drain/fence、WAL/native migration、正式 old/current 对比及约20×写差距仍 OPEN。
