# Serving drain CLI 的配置内 leader 发现（2026-12-09）

## 问题

`server drain begin|end` 原来只向 `--server`（或 `meta_server`）指向的单个
Meta 进程发 RPC。生产负载均衡/种子列表通常不保证该地址就是当前 leader；
follower 的 `BeginServingDrain` 会按设计返回 `ErrNotReady`，于是 operator
必须自己先找出 leader，否则生产 drain 无法从任意已配置成员发起。

## 实现

`servingDrainCommand` 新增只读的配置内发现：

1. 未显式给 `--server` 时，候选列表取 `cluster.Config.MetaServers`（为空则
   退回 `MetaServer`）；显式 `--server` 仍保持单一 exact target，不扫描。
2. `begin`/`end` 先对每个候选发 `authority.serving_drain.status`，只读，
   不产生任何 mutation。
3. 选恰好一个 `Role==leader` 的候选：按 `Term` 取最高；若两个不同 NodeID
   声称同 term 的 leader，则 fail closed，返回 `ErrNotReady`，不猜测。
4. 只向选中的 endpoint 发送一次 begin/end。状态探测失败会聚合到错误里；
   不对 mutation 做跨成员盲目重放，避免“第一次已提交但响应丢失”被第二次
   请求掩盖。
5. `status` 保持原语义：联系指定进程，返回该进程的 applied 视图，不做
   leader 选择。

这不改变 Authority/FSM、drain 记录、epoch、Files barrier、Raft 或卷格式。
它只是 operator CLI 的安全发现，不是 server 端 follower forwarding；真正的
server 转发仍 OPEN。每个候选都必须以同一逻辑 `MetaNodeID`（产品为 `meta`）
认证，和 `nodeMetaEndpoints` 的既有约定一致。

## 测试

新增 `TestServingDrainCLIFollowsReportedLeaderOnce`：两个真实
`cluster.RPCServer`，follower 只实现只读 status（返回 `Follower` +
`LeaderID=meta-1`），leader 使用真实 weighted Authority +
`AdminServingDrainHandler`。配置只含 `MetaServers`，不含 Consensus 成员
私钥。CLI：

- 经配置种子发现 leader，begin 精确落到 leader 的 NodeID，follower 无 drain；
- `end` 同样发现 leader 并精确清除；
- 全部候选都失败时返回 `ErrNotReady` 并聚合每个 endpoint 的错误。

测试是单主机 RPC 机制证据；不证明跨机、掉电、24h 或正式性能。生产
supervisor、server 端 forwarding、动态成员和 >3 成员仍 OPEN。

