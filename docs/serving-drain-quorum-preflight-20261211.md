# Serving-drain preflight: quorum-confirmed leader view (2026-12-11)

本步把 `server drain preflight` 从“所有 seed 的 contacted 本地视图”收敛为
“先发现唯一候选 leader，再由该 endpoint 执行 fresh quorum barrier 并返回同一身份
的稳定 applied cut”。它闭合的是生产 drain/engine cutover 前的一个可直接利用的门禁
缺口，不是跨物理机、掉电或正式性能资格。

## 旧边界

旧 preflight 对每个配置 seed 调用：

```text
authority.serving_drain.status
```

该 RPC 明确返回 contacted process 的 applied 视图，不做 quorum read。它可以发现
一个 seed 不可达、两个同 term leader 或多个 ClusterID，但无法证明候选 leader 在
preflight 时仍能完成 quorum 读。一个已失去多数派但本地仍显示 Active 的旧 leader
可能被误报为 go。

## 新协议

新增 admin-only、空对象请求的：

```text
authority.serving_drain.status_quorum
```

处理逻辑直接调用 `Authority.ViewBarrier`：

1. weighted/HashiCorp 各自的现有实现完成 fresh quorum read，并重新核对当前
   leader/term；
2. callback 在 FSM apply 锁的同一窗口读取 Authority `Status` 和 active
   serving-drain set；
3. 返回结构与本地 `status` 相同，不新增持久记录、不改变 drain begin/end、不激活
   serving，也不清除 migration hold。

HashiCorp `ReadBarrier` 可能向 Raft 追加内部 no-op/barrier 日志；这是获得 quorum
读证明的既有机制，不写入 Authority application journal、serving drain、migration
fence/token 或 Files metadata。因此这里的“只读”指不改变产品应用状态，而不是
Raft 日志字节数恒定。

## Preflight 判定

现有探测全部 seed 的本地 `status` 步骤保留，用于发现不可达 endpoint、ClusterID
漂移和双 leader。随后：

- 候选 leader 必须恰好由一个 endpoint 报告；
- 在该 endpoint 调用 `status_quorum`；
- quorum 返回必须保持同一 NodeID、ClusterID、incarnation、consensus epoch、
  engine、term，且 caller 自身为 leader；
- 必须 Ready、Active、无 Pending，Last/Committed/Applied 一致；
- quorum cut 不得落后于第一次本地探测；允许它因正常业务写而前进，避免把并发写
  误判为失败；
- quorum RPC 失败、候选 endpoint 不唯一或以上任一身份/水位变化都输出
  `leader_quorum_read=false` 和 `decision=no-go`。

新 CLI 对旧 member 不会退回本地 status：旧 member 缺少该 method 时 preflight
直接 no-go。输出格式仍为 `compactfs-serving-drain-preflight` v1，新增 check 名称；
不改变已有字段。

## 验证

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1 -timeout=15m
# ok ... 146.872s

CGO_ENABLED=0 GOWORK=off go test ./cmd/server -count=1 -timeout=20m
# ok ... 57.420s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority \\
  -run '^TestAdminServingDrainHandler' -count=1 -timeout=8m
# ok ... 2.707s

CGO_ENABLED=1 GOWORK=off go test -race ./cmd/server \\
  -run '^TestServingDrainCLIPreflight' -count=1 -timeout=8m
# ok ... 1.409s
```

测试覆盖：

- admin/non-admin、严格空 JSON、Authority 缺失时的 `status_quorum`；
- 真实单 voter weighted Authority 通过 `ViewBarrier` 返回 active stable leader；
- 真实产品 RPC preflight 确实调用 quorum 方法；
- quorum 方法 unavailable 时输出 no-go 且包含失败的 `leader_quorum_read`；
- 既有 endpoint 不可达、engine mismatch、未声明/已声明 drain 负例；
- read-only quorum status 不进入本地 audit 写集。

## 未闭合

- 跨物理机、真实交换机/防火墙、时钟/负载差异、Kubernetes/operator、HSM/KMS 和
  远程审计；
- 物理掉电、torn write、24h；
- 生产默认 engine 仍是 weighted；本步不改变默认；
- 正式性能资格。quorum barrier 的延迟在真实 cross-host 环境尚未测量。

## 源码

- `fs/cluster/authority/admin_serving_drain.go`
- `cmd/server/serving_drain_preflight.go`
- `cmd/server/meta_migration.go`
- `fs/cluster/authority/admin_serving_drain_test.go`
- `cmd/server/serving_drain_preflight_test.go`
