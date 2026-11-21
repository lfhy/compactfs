# 未完成验收

- Native/Afero/FUSE 已用 Meta EOF 修复追加覆盖。FUSE 原子边界是单个内核 WRITE，不能在回复返回全局 offset。没有分布式 POSIX advisory lock。
- 同 inode 的直接上传以整文件计划互斥；已有服务器锁涵盖多种 RPC，须测量后再拆；没有新性能结论。
- 严格共识没有 snapshot 安装、WAL compaction 或成员变更；不能将 eventual follower 的 namespace snapshot 当作 Raft 快照。DataVolume 新旧格式之间没有自动迁移。
- 没有严格组跨 leader 物理 GC；阵列可变操作和修复仍需单写者，待验证对象竞争、成员失败和跨进程重建。
- 已验证单机三进程 quorum 选主、分区、原库重启和 RF3 替补；缺少旧 writer 中途上传、完整故障矩阵、跨物理机新测与百万级多 Writer 对照。
