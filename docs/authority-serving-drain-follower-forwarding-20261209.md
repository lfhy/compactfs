# Serving drain: server-side follower forwarding (2026-12-09)

## 结论

`authority.serving_drain.begin|begin_under_migration|end` 现在可以在任意 Meta 进程接收。
接收方如果是 follower，会按自身 **applied** Authority 视图里的 `LeaderID`/`Term`，从静态
`Consensus.Members` 表找到唯一 leader endpoint，并把原始请求（method + raw payload）通过内部
方法 `authority.serving_drain.forward` 只发送一次。leader 在真正执行前再次校验：

- 调用 principal 必须带 `meta` service role；
- 请求里的 `leader_id` 必须等于本地 `Status.NodeID`；
- 请求里的 `term` 必须等于本地 `Status.Term`；
- 本地 role 必须是 `Leader`。

任一不匹配返回 `unavailable`，不会自动重试或换成员。`begin` 的 `Files.Quiesce` owner barrier
因此始终在 leader 自身执行，drain 记录仍是 leader 的真实 serving generation。

显式 `--server` 现在是单个 exact target：CLI 不再先要求该 endpoint 报告 leader，而是直接把
mutation 发到该进程；如果它是 follower，由 server 端完成上述转发。省略 `--server` 时保留原有
`MetaServers` 只读 status 探测 + 唯一最高 term leader 选择；`status` 仍是 contacted process 的
applied 本地视图，不做转发。

传输失败不会被当作“未执行”而重放：调用方收到错误后必须查询 `status` 再决定。内部 forward
方法不能由 `admin` 身份直接调用，避免绕过普通 admin route；原始调用方 ID 记录在
`caller_id` 中供审计上下文使用。

## 实现

- `cmd/server/meta_serving_drain_forward.go`
  - `newMetaServingDrainForwarder`：只拦截三个 mutation；follower 从静态 consensus 成员表解析
    endpoint；`DialRPC` + 单次 `Call`；没有重试循环。
  - `handleServingDrainForward`：`meta` role、strict JSON、exact `leader_id`+`term`、方法白名单；
    以 `forwarded:<caller>` 的合成 admin principal 调用既有 `AdminServingDrainHandler`。
- `cmd/server/meta_migration.go`：把内部 forward 方法纳入 migration admin 路由，并在
  `newMetaMigrationAdminHandlerWithOwnerDrain` 的 serving-drain 分支前处理。
- `cmd/server/meta_raft.go`、`meta_authority_control.go`、`ha.go`：产品组装均套上 forwarder。
- `cmd/server/serving_drain.go`：显式 `--server` 跳过 discovery，保持“单一 exact target”语义。
- `cmd/server/hashicorp_serving_drain_process_linux_test.go`：drain begin 改为故意发给 follower。

## 验证

### 真实 RPC 单元/集成

`TestServingDrainFollowerForwardsExactLeaderMutation`：

- 两个真实 `cluster.RPCServer`；leader 为真实 weighted single-voter Authority + 真实
  bolt/Memory Files，follower 只提供 forwarder；
- admin 把 `begin` 发给 follower，leader 应用 drain，`Drain.NodeID` 是 leader 的 Authority
  NodeID 且 evidence 非空；follower 自己没有 drain 记录；
- 再经 follower 发 exact `end`，leader 记录清除。

`TestServingDrainForwardRejectsStaleTermAndForeignRole`：

- follower 报 `term+1`，leader 以 “not the exact leader term” 拒绝，未应用 drain；
- `admin` 身份直接调用内部 forward 方法被 “meta service role” 拒绝。

Focused race：`CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server -run
'TestServingDrainFollower|TestServingDrainForward|TestServingDrainCLIFollows' -count=1`
PASS 1.907s。

### 真实产品三进程生命周期

`TestMetaHashiCorpServingDrainExternalProcessLifecycle` 使用当前产品 ELF
（`b17f2c44…` 构建于本提交前源码）和三 `hashicorp-raft` Meta + 三 RF3 Data：

- `drain begin` CLI 显式发到 **follower**（三次运行的 follower 分别为 meta-2/meta-1/meta-2）；
- follower 转发到当时的 leader（meta-1/meta-3/meta-1，term 2）；
- 真实 leader Files quiesce evidence、drain 记录、写拒绝、leader SIGKILL、replacement、
  同根重启追平、第二次 leader SIGKILL、drained 成员自选或 standby 当选、exact End、
  reactivation 与读写全部通过；
- 三次运行覆盖两种合法结果：drained 成员 term 4 自选后 503→exact End 后恢复服务；standby
  term 4 当选后清除 drained follower 的 applied 记录并由 leader 服务。

命令：

```bash
COMPACTFS_META_HASHICORP_DRAIN=1 \
CPFS_META_RESTART_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaHashiCorpServingDrainExternalProcessLifecycle$' \
  -count=3 -v -timeout=15m
```

结果：PASS 8.00s / 7.05s / 6.37s（包 21.435s），三次均记录
`serving drain begin forwarded from follower ... to leader ...`。

## 边界

- 这是同宿主 loopback 多进程 + 真实 mTLS HashiCorp 进程证据，不是跨物理机、物理掉电、
  24h retention 或正式性能资格。
- 静态成员表目前是三 voter；动态 AddVoter/RemoveServer、manifest/mTLS pin 更新和生产
  systemd/K8s/operator supervisor 仍未实现。
- forward 是单次 RPC；如果响应在 leader 已应用后丢失，调用方必须查 `status`，不得盲目重放。
  这与现有 drain CLI 的 applied/ACK 边界一致。
- 未改变 Authority/FSM/wire payload/Raft/卷格式/Sync/RF3/Lease 确认边界。

