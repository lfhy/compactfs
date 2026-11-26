# HashiCorp native Apply 期间的服务就绪状态

HashiCorp Authority 在 Raft command 已经 quorum commit、Authority journal 的 Committed 已持久化、
native Apply 尚未完成时，会正常出现 Pending=true 与 Applied<Committed。旧 decorate 将这个窗口
额外折算成 Ready=false/Active=false；Meta 的 100 ms runtime loop 看见 !Active 后会关闭 Files 及其
WebSocket，可能取消正在完成该提交的客户端。weighted 已明确区分这一正常窗口。

[实现](../fs/cluster/authority/hashicorp_authority.go)只移除 decorate 对 Authority Pending/Applied 的额外依赖，保留底层 engine Ready、
角色、term、activeTerm、suspended 与 poison 条件。激活仍要求完整应用前缀；Transact 的显式
prefix 检查、公共 proposal gate、VerifyLeader、View/Check 的 ReadBarrier 与 raftApplyMu，以及
snapshot 的完整 cut 校验均保留。状态为 Active 不等于请求已经完成 native Apply，更不等于可提前确认。

底层 utils/hashicorpraft.Status.Ready 仍依赖上游 dispatch watermark；上游 AppliedIndex 表示发送至
FSM，不代表 native Apply 已完成。本步没有声称消除 commit 至 FSM dispatch 间的所有短暂就绪变化，
也没有调整健康检查与已发布 Files 的 Term/Activation 绑定；这些边界分开跟踪。

## 回归与真实运行

确定性回归使用真实单 voter HashiCorp mTLS runtime 与同步 bbolt native domain，在 journal durable commit 之后暂停
native transaction。底层 engine dispatch Ready 后，保持 Pending=true/Committed>Applied 与原 Term/Activation，
检查 Ready/Active 仍真、原 commit 尚未返回、native watermark 仍为零；Check/View/Transact 各有 60 ms
期限，均不得准入或执行回调。释放后确认 native/Authority Applied/DomainApplied 对齐，fresh read 成功。
这是[本地 FSM 回归](../fs/cluster/authority/hashicorp_apply_readiness_test.go)，没有启动完整 Meta 服务。

旧表达式负控在目标 Active/Ready 断言精确失败，package 0.229 s；恢复后 focused 通过（0.400 s），
没有用 timeout 或编译错误代替负控。

独立固定 b95e5f2 archive 加本修复的三 HashiCorp Meta/三 RF3 Data 实际产品 netns：普通 17.025 s、
实际 race 产品加 race harness 28.619 s，均通过；各自 binary/三份 harness SHA 前后未变，owned process、
namespace、bridge 和相关 route 恢复。它未包含后续提交的离线 inventory 修复；两者作用范围分开绑定。

首次主树全仓测试因 inventory 跨秒幂等缺陷失败，原日志保留；该缺陷已独立提交为 3a83753，
本步恢复到其上重新验证：affected Authority+cmd/server 35.945 s、full test 34.297 s、affected race
48.944 s、vet 1.126 s、纯 Go trimpath build 2.916 s 全部 exit 0；CGO=0/race=1、GOWORK=off，
短 TMPDIR 和全部运行数据在 disk4。以上时间是功能门禁耗时，不是性能结果。

## 触发背景与证据边界

在尚未提交的 direct.publish_commit 候选验证中，同宿主三 HashiCorp Meta/三 RF3 Data 的实际 race
产品及 harness 在恢复多数派后的 baseline WriteAt 收到 EOF；普通产品同一门禁通过。
原日志没有逐次 runtime retirement 事件，因此不能断言该次 EOF 已动态归因于此状态窗口。
独立 paused native Apply 回归及旧表达式负控用于确认本步修复的具体错误。
原失败和进程/网络清理记录保留于 disk4 隔离根，不覆盖为成功，也不对 mutation 增加自动重试。

公开[摘要 JSON](hashicorp-native-apply-readiness-20261126.json)区分主树父提交 `3a83753` 与产品 archive 来源。
证据根：`/srv/compactfs-xfs/disk4/cpfs-hashicorp-apply-ready-20261126.NnL6NUw0`；最终 manifest 20 个记录，SHA-256 `3ba335bf229b2e2976f77d5456282e230c3db9d07b14ed3e24c0c276bfcb3723`。
此前候选正常/race 门禁和失败仍在 `cpfs-publish-commit-ab-20261126.wb3alq0r/hashi-gates`，
其 manifest SHA-256 为 `f25c874b80e33cfdcfc2288989835355c97bfba485afb91db2d7e7a5d8a3b1e9`。

该步不改变卷、WAL、command、snapshot 格式或新增分布式接口，不减少 Sync/quorum/RF3，
无吞吐结论；同宿主测试不能外推跨物理机、整机掉电或完整生产迁移资格。
