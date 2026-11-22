# 未完成验收

- Native/Afero/FUSE 已用 Meta EOF 修复追加覆盖。FUSE 原子边界是单个内核 WRITE，不能在回复返回全局 offset。没有分布式 POSIX advisory lock。
- 已存在范围内同 inode 不同窗口可并行，重叠同窗口或改变 EOF 仍互斥。共享 Meta RPC 锁仍覆盖多个控制调用，尚未做负载下细分；并行验证没有得出吞吐结论。
- 严格共识已支持本机 applied opaque snapshot 与启动恢复，但 WAL 仍完整保留；没有 InstallSnapshot/落后节点追赶、WAL compaction 或在线成员变更。Authority 尚未提供 namespace/placement/writerlease 同一前缀 payload，不能将 eventual follower 的 namespace snapshot 当作 Raft 快照。DataVolume 新旧格式之间没有自动迁移。
- 没有严格组跨 leader 物理 GC；阵列可变操作和修复仍需单写者，待验证对象竞争、成员失败和跨进程重建。
- 已验证 SIGSTOP 旧 writer 在首个 Data PUT 前持 lease/STS 暂停；admin 精确撤销后迟到 commit 返回 ESTALE，跨多数分区和新 leader FenceAll 后旧 writer 不发布、新窗口持久。暂停点不是已发送 commit frame；缺少真正网络延迟中的 commit frame、上传中途 heartbeat、完整故障矩阵、跨物理机新测与百万级多 Writer 对照。
- 持久 writer lease 已覆盖 direct 写计划的 Acquire/Renew/Release 和提交 admission，并新增 admin-only 精确/选择 Revoke、条件 Fence、List RPC 与 `cpfs server writerlease` CLI。exact revoke 强制非零 `{id, epoch, fence}` 并已在真实三进程 admin revoke 后证明 ESTALE 与旧窗口不变。domain 全局 `Epoch` 可被其他 writer 推进；客户端已要求续租 epoch 严格前进而非 `+1`，以同 lease ID、精确 fence 和有效期限约束，并有协议回归。`direct.renew_object` 已能为已 prepare、未 publish 的对象重签 STS，期限被 lease 与 placement reservation 共同封顶；签发失败会保留已提交的新 epoch 并清空旧读票，客户端必须 abort。真实三进程 proxy 回归已证明 epoch 6→7 后仅新 STS 完成三副本 PUT/publish，commit 前 mapping 仍旧、commit 后读回新正文；本次未执行 direct 路由。该能力只覆盖后续 PUT 或显式重试，不能撤销已经准入并正在传输的 bearer PUT，也没有自动按 Data PUT 过期错误重签重试或上传期间 heartbeat；跨 leader 物理 orphan GC 仍待完成。Lease 是 WAL-only domain，普通重启依赖完整 Authority 重放，尚未实现 Raft snapshot/install 或日志压缩。v2 revoke 事件兼容新 reader 重放 v1/v2，旧 binary 对 v2 fail closed，回滚依赖升级前 journal/备份。
