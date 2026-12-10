# HashiCorp consensus bootstrap preflight（2026-12-10）

## 问题

`--hashicorp-membership-plan` 表示完整 voter 集，计划中的 `bootstrap_sha256` 却永久绑定启动静态成员集。此前命令层只校验了配置字段形状：`--hashicorp-join-existing` 可以配一个计划路径而没有任何静态 bootstrap 集，缺失计划或计划属于另一 bootstrap 集的错误也要等到后续启动路径才出现。这样会把确定无效的切换配置带过命令层，增大进程启动和退出时的现场噪声。

## 本步行为

`cmd/cluster.ApplyConsensusOverride` 现在在配置发布后、任何网络监听或 Authority marker 之前执行只读 bootstrap preflight：

- `join_existing=true` 必须同时提供 `membership_plan_file`；
- 使用计划时必须显式提供静态 bootstrap 集，不能把“完整 voter 计划”当成 bootstrap 上下文的替代品；
- 计划文件按 `conf.ExpandUser` 解析后必须是存在、canonical、自摘要有效的计划；
- `utils/hashicorpraft.ValidateMembershipPlanForBootstrap` 复用 engine 自身的校验，要求计划的 cluster/group、bootstrap digest、本地 advertise 和 join 模式一致：
  - bootstrap 成员的本地实例不得带 `join_existing`；
  - join 实例必须不在 bootstrap 集内，但必须在计划 voter 集内；
  - 计划不能属于另一 bootstrap 配置。

该 API 只读，不创建 identity、marker、listener、目录或 Raft 文件，也不改变计划和 Raft configuration log 的职责：计划仍是 operator authorization，成员变更仍只能由 `AddVoter`/`RemoveServer` 的配置日志提交。

## 测试

- `TestApplyConsensusOverrideValidatesMembershipPlanBootstrap`：真实 canonical plan 文件、静态 bootstrap 与本地 voter 一致时接受。
- `TestApplyConsensusOverrideAcceptsJoinPlanWithBootstrapContext`：join voter 在计划中、但不在 bootstrap 集中时接受。
- `TestApplyConsensusOverrideRejectsUnverifiableMembershipBootstrap`：无 bootstrap 的 join、无计划的 join、缺失计划文件、计划绑定另一 bootstrap 集均确定拒绝。
- 受影响包测试：`CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster ./utils/hashicorpraft -count=1`，`cmd/cluster` 46.950s、`utils/hashicorpraft` 14.645s。
- focused race：`CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster ./utils/hashicorpraft -run 'TestApplyConsensusOverride|TestParseHashicorpOverrideMaterial|TestMembershipPlan' -count=1`，PASS 1.093s/1.525s。
- 全仓 `CGO_ENABLED=0 GOWORK=off go test ./...` PASS（最终 `cmd/cluster` 46.003s；先前同源码全量运行 `cmd/server` 60.526s、`fs/cluster/authority` 150.581s、`fs/cluster/files` 142.251s）。
- 全仓 `CGO_ENABLED=0 GOWORK=off go vet ./...` PASS；`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` PASS。

这些测试只证明本地配置门禁。未新增跨物理机、物理掉电、K8s/operator、HSM/KMS、远程审计、24h 或正式性能资格；生产默认 engine 仍为 `weighted-raft`。真实多进程 HashiCorp 路径和既有 member plan 测试的回归在仓库总门禁中覆盖。

