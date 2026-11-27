# HashiCorp Authority netns 旧 leader 失活断言（2026-11-28）

真实 Linux veth/netns Authority 门禁在隔离旧 leader 后，现在先轮询该进程的本地控制
状态直到 `Status.Active=false`，再通过同一进程的 Authority API 发起一次事务；事务必须
返回 `NotLeader`、`NotReady` 或 `Indeterminate`，不能返回结果。双 follower 隔离段也先
等待 leader 失去 `Active` 再发起拒写请求，避免把一次瞬时 transport error 当成多数派门禁。
随后才等待剩余两个 voter 选主、提交新事务并让旧节点恢复追赶。

控制 stdin 只用于观察/调用该进程，Raft 流量仍完全经过被关闭的 namespace veth；这增强了
同宿主多数派/旧 leader 证据，不构成跨物理机、交换机隔离、shared-block fencing 或掉电
资格。生产代码、WAL、TLS、quorum、Sync 和确认边界未修改。
