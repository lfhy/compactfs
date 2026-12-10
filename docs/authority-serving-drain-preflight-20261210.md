# Serving drain preflight：只读 operator 门禁（2026-12-10）

## 动机

生产 rolling drain 与 Authority 引擎切换前，需要一个可审计、失败关闭的统一前置检查：
至少一个活跃稳定 leader、同一 cluster、期望的 engine 与成员集合、以及没有未声明的
active serving drain。此前 `server drain status` 只返回联系到进程的 applied 视图，
`--expect-node` 只保护 begin 的目标身份，操作者仍需手工跨成员核对。

本步新增只读 `server drain preflight`。它不 begin/end/转发任何 mutation，不新增 wire
method，也不改变 Authority、Files、快照或 drain 记录格式。

## 命令与检查

```bash
compactfs server drain preflight \
  --cluster-config /etc/compactfs/admin.json \
  --expect-engine weighted-raft \
  --expect-members meta-1,meta-2,meta-3 \
  [--allow-drained meta-2] [--server https://meta-1:8443]
```

对每个配置的 Meta 种子（或唯一 `--server`）调用现有只读
`authority.serving_drain.status`，输出 canonical JSON
`compactfs-serving-drain-preflight` v1：

- `endpoints_answered`：每个种子都必须应答，任何探测错误即 no-go；
- `unique_leader`：恰好一个回答者报告 `Leader`；同 term 或旧 term 的第二个 leader
  也拒绝，避免在分裂窗口放行；
- `leader_stable`：该 leader `Active=true`、`Pending=false` 且
  `Last==Committed==Applied`；
- `cluster_identity`：所有回答者 `ClusterID` 非空且一致；
- `expected_engine`：设置 `--expect-engine` 时所有回答者 `Consensus` 必须匹配；
- `expected_members`：设置 `--expect-members` 时唯一 NodeID 集合必须精确相等；
- `drains_declared`：每个 active drain 都必须在 `--allow-drained` 中，且每个声明的
  drain 必须真实处于 active；默认要求零 drain。

`decision=go` 才返回 0；任何失败写完整 JSON 后返回 `ErrNotReady`，便于 shell
`set -e` 停止运维脚本。`--expect-members/--allow-drained` 拒绝重复、空值和未 trim
的 NodeID；`--expect-engine` 只接受 `weighted-raft` 或 `hashicorp-raft`，其它 action
使用这些 flag 会在本地失败。

## 验证

```bash
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run 'TestServingDrainCLIPreflight' -count=2
```

真实 leader Authority + 真实产品 `Files.Quiesce` handler 与第二个只读 follower RPC
server 覆盖：clean cluster `go`；engine 不匹配 `no-go`；未声明 drain `no-go`、声明后
`go`；follower 不可达 `no-go`；以及严格解析负例。`-count=2` PASS 0.448s。

## 边界

- 这是 contact-view 门禁，不是 quorum 线性化读；探测之间仍可能有 leader/term 漂移，
  begin 自身继续按 exact stable cut 校验。
- 不覆盖 under-migration（成员 inactive）场景；那需要 `drain begin --migration-id`
  的 hold 路径与对应证据。
- follower serving drain 仍未实现；本命令不会把 follower 目标改道到 leader。
- `>3` 成员、动态成员、外部 supervisor/K8s operator、HSM/远程审计、跨物理机、
  物理掉电、24h 与正式性能仍 OPEN。
## 产品回归

提交后用当前产品 ELF 重跑既有真实多进程生命周期，确认新的 `--expect-node` 与 preflight
没有改变 begin/status/end 语义：

- `TestMetaServingDrainExternalProcessLifecycle`（三 weighted Meta + 三 RF3 Data，
  真实 begin→leader SIGKILL→replacement→同根重启→精确 End→写读）PASS 4.289s；
- `TestMetaHashiCorpServingDrainExternalProcessLifecycle`（三 HashiCorp Meta mTLS +
  三 RF3 Data）PASS 6.085s。

两者都是同宿主 loopback 真实进程，不是跨机、物理掉电或 24h 资格。
