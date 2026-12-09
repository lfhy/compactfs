# HashiCorp Raft 计划内成员变更（2026-12-09）

## 目的与边界

`utils/hashicorpraft` 之前把 `staticConfigurationLogStore` 收紧为只接受
`Options.Members` 的精确静态配置，因此任何 `AddVoter`/`RemoveServer` 都会被
`ErrConfiguration` 拒绝。本轮增加一层**operator-staged membership plan**：

- plan 是版本化、按节点目录持久化的目标 voter 集，不是共识记录；
- 真正的成员变化仍然只能由 Raft configuration log 提交；
- plan 只决定“允许哪些 server 进入配置”和“哪些 mTLS pin 可用”；
- 没有全局锁、进程内 mutex、TTL 或本地文件直接改配置的旁路。

这不是跨机、掉电或正式性能证据，也不代表产品 CLI 已完成接线。本轮只闭合
adapter 的可测试内核。

## 格式

文件 `utils/hashicorpraft` 目录下的 `membership-plan.json`：

```json
{
  "format": "compactfs-hashicorp-raft-membership",
  "version": 1,
  "cluster_id": "...",
  "group_id": "...",
  "revision": 2,
  "bootstrap_sha256": "启动静态成员集的 canonical digest",
  "previous_sha256": "上一版 plan digest",
  "previous_members": [{"id": "...", "address": "..."}],
  "members": [{"id": "...", "address": "..."}],
  "peer_certificates": {"id": "sha256"},
  "digest": "自身 canonical digest"
}
```

约束：

- `bootstrap_sha256` 必须等于 `Options.Members` 的 canonical digest；identity
  仍绑定启动配置，不因动态成员变化重写 identity。
- `revision` 单调递增；替换已有 plan 时必须 `revision+1` 且
  `previous_sha256` 等于旧 digest，`previous_members` 与旧 `members` 逐项一致。
- plan 的 `members` 只包含 voter；重复 ID/地址、缺失证书 pin、非 canonical JSON
  都 fail closed。
- `previous_members` 允许节点在“旧配置尚未 RemoveServer”时安全重启；它只用于
  历史/启动配置校验，不会让已移除成员重新进入 target。

## engine 行为

- `Open` 自动读取目录中的 `membership-plan.json`；调用方也可传
  `Options.Membership`，但必须与磁盘 plan digest 一致。
- `Options.JoinExisting=true` 用于不在 bootstrap 集内的新节点：不调用
  `BootstrapCluster`，空 store 等待现有 leader；没有 plan 直接拒绝。
- `Node.AddVoter(id,address)` 只接受 plan 中的 exact ID/address。
- `Node.RemoveServer(id)` 只接受“当前配置中存在、plan 已故意排除”的成员；
  仍在 plan 中的成员必须先发布下一版 plan。
- `Configuration(ctx)` 返回当前 durable voter 集，仅为本进程观察，不是 quorum read。
- `staticConfigurationLogStore` 对历史日志接受
  `bootstrap ∪ previous_members ∪ members` 内的配置；对运行时配置接受
  `previous_members ∪ members` 内的配置。每个 configuration log 仍由 Raft
  提交与持久化，adapter 不生成旁路配置。

## 测试

`utils/hashicorpraft/membership_test.go`：

- plan 格式/摘要/revision 链/join 约束/本地不在 plan/重复成员等负例；
- 无 plan 时 `AddVoter`/`RemoveServer` 返回 `ErrMembershipPlanRequired`；
- 三节点真实 in-process Raft：plan 1 启动 → plan 2 重启 → node-4
  `JoinExisting` 加入 → leader `AddVoter` → 四节点提交并读回 → plan 3 移除
  node-1 → `RemoveServer` → 三节点继续提交 → 幸存者重启后继续接收新提交。

命令：

```text
CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft -run TestMembershipPlan -count=3
CGO_ENABLED=1 GOWORK=off go test -race ./utils/hashicorpraft -run TestMembershipPlan
```

结果：普通 `-count=3` PASS（约 2.0s），race PASS（约 1.7s）。均为同宿主
in-process adapter 测试，不是真实三进程、SIGKILL、跨机或掉电资格。

## 仍 OPEN

- Authority/server 产品 CLI/RPC 接线，以及 plan 在 `authority/hashicorp/` 目录的
  发布/审计流程；
- 在线安装 plan（当前需要重启进程加载新 transport pin）；动态 mTLS 证书轮换；
- 真实三进程 add/remove + SIGKILL + 旧 leader 拒绝演练；
- >3 成员编排、跨物理机、物理掉电、24h retention 与正式性能。

卷格式、wire protocol、Sync、RF3、Lease/Fencing 和 application journal 均未改变。

