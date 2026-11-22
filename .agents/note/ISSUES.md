# 未完成验收

- Native/Afero/FUSE 已用 Meta EOF 修复追加覆盖。FUSE 原子边界是单个内核 WRITE，不能在回复返回全局 offset。没有分布式 POSIX advisory lock。
- 已存在范围内同 inode 不同窗口可并行，重叠同窗口或改变 EOF 仍互斥。共享 Meta RPC 锁仍覆盖多个控制调用，尚未做负载下细分；并行验证没有得出吞吐结论。
- 严格共识没有 snapshot 安装、WAL compaction 或成员变更；不能将 eventual follower 的 namespace snapshot 当作 Raft 快照。DataVolume 新旧格式之间没有自动迁移。
- 没有严格组跨 leader 物理 GC；阵列可变操作和修复仍需单写者，待验证对象竞争、成员失败和跨进程重建。
- 已验证单机三进程 quorum 选主、分区、原库重启和 RF3 替补；缺少旧 writer 中途上传、完整故障矩阵、跨物理机新测与百万级多 Writer 对照。
- 持久 writer lease 已覆盖 direct 写计划的 Acquire/Renew/Release 和提交 admission，并新增 admin-only 精确/选择 Revoke、条件 Fence 与 List RPC。Renew 会重签窗口读取 STS，后续 `direct.prepare` 使用新期限；已签发但尚未使用的单对象上传票仍只到旧期限，慢路径依赖在窗口边界续租。Lease 是 WAL-only domain，普通重启依赖完整 Authority 重放，尚未实现 Raft snapshot/install 或日志压缩。v2 revoke 事件兼容新 reader 重放 v1/v2，旧 binary 对 v2 fail closed，回滚依赖升级前 journal/备份。管理命令尚未封装为独立 `cpfs` 子命令；fence/撤销后孤儿不可变对象的跨 leader 物理 GC、三进程迟到 writer 故障证明仍未完成。
