# HashiCorp dispatch backlog 生命周期修复（2026-11-26）

本步防止已激活 leader 因正常 commit-to-FSM-dispatch 落后短暂丢失 Ready，从而被 Meta 关闭文件服务。它不放松写入、读取、quorum、native Sync 或完整前缀准入。基线为 `48f7939`；post-commit quorum proof 性能功能完整保存在隔离 source/patch，此提交不包含它，也没有新的吞吐结论。

实现位于 [Authority HashiCorp adapter](../fs/cluster/authority/hashicorp_authority.go)。`utils/hashicorpraft.Node.Status.Ready` 仍按上游派发水位和 Commit 计算；该水位不表示 native FSM 已完成。此前 Authority 直接复制这个进度 Ready，Meta 每 100ms 根据 `!Active` 退役服务，可能取消正在执行的 Files RPC。

现在只在 Started、Leader、已知自身 leader ID/address、非零 term/activation、同 term 已激活、非 suspended、非 poisoned，且明确 `Applied < Commit` 的 dispatch backlog 下保留这一代 Authority 生命周期 Ready。底层 Node/engineStatus 的进度 Ready 保持不变。首次激活、role/term 变化、关闭、migration fence、deactivate 与 poison 仍拒绝。

生命周期 Status 不是当前多数派或持久化证明。原 `hashicorpTransact` 中 VerifyLeader、term/Node.Ready、Authority stable native prefix 检查保持逐字节逻辑；原 `hashicorpView` 的 VerifyLeader、ReadBarrier、term/Node.Ready 及 Apply 锁保持。native Apply 未完成时仍不能提前返回确认，任何操作错误继续向上传播。无新公开接口、CLI/TOML 开关、协议、事件或卷格式。

真实失败与归因界限：

- proof 候选最初产品门禁中，weighted 普通/实际 race 与 HashiCorp 普通通过；HashiCorp 实际 race 在多数派网络恢复后、准备 paused writer 的基线文件时，WriteAt 已成功，随后的 file.sync 遇到 EOF。尚未执行后续 leader SIGKILL。原日志缺少 retirement 状态，不能唯一归因。
- 另一次固定为单次的 baseline48 诊断运行，仅在退役分支加安全状态日志，不含 proof 或 lifecycle fix，再次失败于单 follower 隔离时的多数派 create_data。捕获到 serviceRetiring=false、同 term2/activation1、RoleLeader、Pending=false、应用 Last/Committed/Applied 均6，但 Ready/Active=false 的真实退役；后续 Hashi 状态采样报告 Ready=true、Commit/dispatch 均91。这证明实际出现同代瞬态 Ready 退役与 EOF，但不是原 file.sync 失败的精确重放，也没有捕获原瞬间的 Commit/dispatch 差值。诊断 patch 不进入产品源码。
- [新增回归](../fs/cluster/authority/hashicorp_dispatch_readiness_test.go) 使用真实单 voter HashiCorp、mTLS 配置与 native bbolt。暂停实际 native Apply，通过逐个独立提交 128 条 barrier 填满 Raft v1.8.0 的真实 FSM 队列，第129条已提交却不能派发，稳定观测120ms。旧代码精确失败；修复保留同代 Active，但 Check/View/Transact 在 native 暂停期间超时且不执行回调，恢复后逐 future join 并校验 native watermark/Authority prefix。没有覆盖远端 quorum 流量或物理掉电。原 paused-native 回归文件及 generic Node.Status 字节不变。

验证结果（wall time，仅表示门禁耗时）：

| 门禁 | 结果 |
| --- | --- |
| 旧代码真实 dispatch backlog 负控 | 精确失败，2.835s；源码未变 |
| 修复 focused 普通 / race | 5.511s / 10.812s，通过 |
| root 受影响 Authority/server | 33.977s，通过 |
| root go test ./... | 34.015s，54包通过，其中21包cached |
| root 相关七包 race | 51.846s，通过 |
| root vet / build | 1.464s / 3.486s，通过 |
| 三Meta三RF3 Hashi netns 普通 / 实际race产品+harness | 20.615s / 37.020s，通过，非SKIP |

普通CGO_ENABLED=0、race=1，均GOWORK=off。数据只在disk4隔离目录，TMPDIR为短路径；全Go及根/嵌套mod/sum共1362输入、生产加module共715输入逐SHA绑定，root与产品源一致，前后未变。两个产品ELF单独绑定；产品180项artifact复核，owned进程、六个实际端口、namespace/bridge/route和mount引用检查完成。原root失败与诊断失败保留，没有删除或修改原产品测试。

完整机器记录见[本步JSON](hashicorp-dispatch-readiness-20261126.json)。私有证据根为 `/srv/compactfs-xfs/disk4/cpfs-hashi-dispatch-lifecycle-20261126.o728qhxs`；`final-evidence-index.json` SHA256为 `6b1f056eb55165fc81f1fe25fca97795279e9e065293b1e15568ba933b9eba82`，产品manifest SHA256为 `e8661c4b89e6f64118ec02e002499c37da82a0e8cb3a7295b3e78c8646763c5f`。原始带身份日志、配置和密钥只留隔离目录。

运维不新增参数或卷迁移步骤；原升级、fencing、备份和回滚约束继续适用。本轮没有停止或操作用户服务。

post-commit proof 仍需在本修复提交后恢复并重绑源码、完整门禁、真实产品与预声明 A/B；旧准备矩阵与未通过的产品门禁保持原件，均不能当新 HEAD 资格。正式单/多 Writer 性能、真正 group commit、全局 dirty generation 退役、完整生产迁移 rollout、在线 RAID/EC 故障写、跨物理机与物理掉电继续按[验收总表](multiwriter-acceptance-matrix.md)记录。
