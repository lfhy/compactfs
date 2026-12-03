# HashiCorp 首启业务放行计划与恢复（2026-12-04）

本步增加独立的本地 operator API 和 `server migration-serving-release prepare|resume`：先持久保存完整目标的固定授权计划，再逐成员补齐计划中的原始授权字节。它解决调用方已验证外部证明之后的 release intent 保存及部分授权恢复；**它继续信任 operator 对 opaque proof 的验证声明，不解析或验证该 proof 的转换含义。** 它不自动消费 capture/effects/follower 证据，不驱动原 v6 coordinator 进入 serving，也不是新的 Raft 决策或全员原子切换。

本步局部验收通过。父提交为 `bdd51af7455e78fe3b4828a16db03b9b1920ed9c`；9 个 Go 文件（5 production、4 tests；4 modified、5 new），完整 1,668 Go/module 输入在五项门禁前后逐 SHA 保持一致，原 1,663 输入中 1,659 未变。源码、实际执行的 8 个受影响包父测试 ELF、产品 ELF、完整命令/日志及四组实际产品 artifact 的哈希见[机器记录](hashicorp-serving-release-plan-20261204.json)。产品 ELF 是父版本加本步 dirty 源码的构建，已留存；不是提交后 clean HEAD 的性能资格。实际 Go 1.26.0/linux amd64，go.mod 最低 1.25.0，依赖无变化。

| 入口 | 源码 |
| --- | --- |
| `PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition`、`ResumeHashiCorpFirstStartServingRelease`、v1 plan/结果 DTO、Load/Marshal | [hashicorp_first_start_serving_release.go](../fs/cluster/authority/hashicorp_first_start_serving_release.go) |
| no-replace 发布及重建 file/parent Sync 边界 | [hashicorp_first_start_serving_release_io.go](../fs/cluster/authority/hashicorp_first_start_serving_release_io.go) |
| 复用原单成员 authorization builder/publisher 与 serving Gate | [hashicorp_first_start_serving.go](../fs/cluster/authority/hashicorp_first_start_serving.go) |
| CLI 参数、deadline、sanitized 输出 | [migration_serving_release.go](../cmd/server/migration_serving_release.go)、[command.go](../cmd/server/command.go) |
| 实际产品进程夹具 | [Meta](../cmd/server/first_start_serving_process_linux_test.go)、[Auth](../cmd/auth/first_start_serving_process_linux_test.go) |

`Prepare(ctx, planPath, directories, service, completionDirectory, proofBytes, authorizedAt)` 返回 `HashiCorpFirstStartServingReleasePlan`；`Resume(ctx, planPath, directories)` 返回 `HashiCorpFirstStartServingReleaseResult`。完整公开名称见上表；`HashiCorpFirstStartServingReleaseCompletePath(planPath)` 返回 `planPath + ".complete"`。原单成员 trusted-operator publisher 仍保留兼容，新 CLI 不会隐式调用它绕过 plan。

## 固定计划与逐成员放行

plan 格式为 `compactfs-hashicorp-first-start-serving-release-plan`，`format_version=1`、`phase=release_pending`。它保存 service、target migration/digest、hold/release/completed inventory SHA、原 completion 成员及完整 marker、原 completion 目录、proof 原字节和 SHA、固定 UTC RFC3339 授权时间，以及按 NodeID 排序的完整目标集合。每个成员保存精确目录、将发布的完整 canonical authorization 字节和 SHA。整体 SHA 覆盖去掉自身 SHA 字段的 canonical plan；不是签名，也不证明 proof 内容真实。

首次 Prepare 要求所有成员授权尚不存在，完整核验每个 root 的原 target/sidecar/hold/release/completed inventory 绑定以及 completion 链，再 no-replace 发布 plan 并完成 file/parent Sync。**Prepare 不发布任何 serving grant。** 已存在 plan 的 Prepare 重试只能使用原 service、完整相同 root map、proof 字节、completion 目录及授权时间；验证当前静态链和已存在授权后，重建原 plan 的持久化边界，不重新选择 leader、时间、证明或 completion。

Resume 先载入并验证原 plan，要求 caller 仍给出完整精确 root map，并预检所有已有授权：缺失可以补齐，已有文件必须逐字节等于计划；漂移直接拒绝，不能覆盖。每次 Resume 在任何新 grant 之前重新 Sync 原 plan 文件及父目录，随后逐成员发布缺失的原始 grant 字节，并分别完成文件/父目录 Sync。最后再验证完整静态链与全员精确授权，发布 `compactfs-hashicorp-first-start-serving-release-complete` v1 sidecar；它只绑定原 plan SHA。plan 自身保持原字节和 `release_pending`，成功完成由旁边的 `.complete` 表示，不改写原计划。

这不是跨目录事务，也不依赖新 quorum、进程 mutex、TTL 或 leader 任期来协调放行。部分 grant 发布后，已经授权的成员可以通过原 fresh quorum/generation/lease/fencing Gate 执行业务；未授权成员仍 held。因而 `release_pending` 不表示“从未执行过业务”。新 consumer 不重新捕获证明，不用更新后的 inventory、term、timestamp 或新 proof 修补原计划；业务 tail、合法重选主和冷恢复之后仍使用原计划和历史 completion。

错误返回零结果，不表示磁盘没有变化：plan、某个 grant 或 `.complete` 可能已可见或已持久；file/dir Sync 或 stdout 出错不能撤销它们。不得因返回错误就删除或替换这些证据。使用原 plan 和完整 root map 重试 Resume；它重新核验字节并补做持久化边界。stdout 短写也会报告 I/O 错误，同时保留已发布文件。这些是本地文件系统 Sync 契约，实际掉电测试仍未完成。

## 边界与资源限制

proof 必须非空且至多 32 MiB；完整编码 plan 至多 64 MiB，包含 base64 proof、所有 grant 字节及最终 SHA。成员数量受原 65,536 记录上限约束。Load/Marshal 验证 v1 schema、digest 及 plan/completion/每份 authorization 的内部字段绑定；Prepare/Resume 再读取当前每个 root 的原 target/hold/sidecar/release，精确核验全员集合和静态链。它不把 opaque bytes 当作自动验证的 transition proof。plan 内含原 proof，权限为 0600；CLI 仅输出摘要，不打印 plan/proof 内容。

目标 root map 必须恰好覆盖原固定 target，目录身份精确、规范化后不能重复或互为祖先/子目录。plan 和 `.complete` 必须都位于所有 target Authority roots 之外，不能与任一 root 重叠；父目录预先存在，拒绝路径及祖先 symlink。CLI 的 destinations 输入是 canonical JSON map。该路径校验沿用受信任本地 operator 文件系统边界，不声称抵御恶意并发祖先替换或提供跨目录原子性。

原本只有 leader 执行初始化及发布 Complete。followers 可以引用同一个精确目标内的原 completion 成员，不必先成为 leader，也不要求它们有当前产品 owner。新 consumer 只验证静态证据链/计划/授权，不观察或哈希运行中的 `raft.db`，不取得新的 ReadBarrier 或本地 native 内容证明；当前本地 follower cut 证据仍是另一未完成任务。原 capture v1、effects/Native/Durable verifier 的 leader/barrier/owner 契约不被放宽。

CLI 默认 whole-operation `--timeout=2m`，Run 同时响应 SIGINT/SIGTERM；底层 API 接收 caller context。ctx 在步骤之间检查，不能强制中断正在执行的 kernel Sync，也不把 context deadline 解释为“未发布”。本步不改变原 quorum、RF3、Native Apply/Sync、ACK/Close、卷/WAL/快照或既有 marker 格式。新增 plan/complete 自带独立 v1 格式。

## 操作入口

这是本地文件系统 operator 命令，不 dial Meta/Auth，也不向服务端传入任意路径。调用方必须先独立验证完整 target 的外部转换证明。下面路径只展示参数关系；每个 service 使用自己完整的 Authority root 集合、原 proof 和原 completion。

`destination-dirs.json` 必须由 canonical `json.Marshal(map[string]string)` 生成，无额外换行，例如：

```json
{"meta-1":"/srv/compactfs-xfs/disk2/owned-rollout/authority/meta-1","meta-2":"/srv/compactfs-xfs/disk2/owned-rollout/authority/meta-2","meta-3":"/srv/compactfs-xfs/disk2/owned-rollout/authority/meta-3"}
```

```sh
cpfs server migration-serving-release prepare \
  --config= --service meta \
  --plan-file /srv/compactfs-xfs/disk2/owned-rollout/serving-release-plan.json \
  --destination-dirs /srv/compactfs-xfs/disk2/owned-rollout/destination-dirs.json \
  --completion-directory /srv/compactfs-xfs/disk2/owned-rollout/authority/meta-1 \
  --proof-file /srv/compactfs-xfs/disk2/owned-rollout/original-verified-proof.bin \
  --authorized-at 2026-12-04T00:00:00Z --timeout 2m

cpfs server migration-serving-release resume \
  --config= \
  --plan-file /srv/compactfs-xfs/disk2/owned-rollout/serving-release-plan.json \
  --destination-dirs /srv/compactfs-xfs/disk2/owned-rollout/destination-dirs.json \
  --timeout 2m
```

Auth Prepare 使用 `--service auth` 和自己的三 root。Prepare 成功 stdout 只有 `action/plan_sha256/members`；Resume 成功增加 `complete:true`。Resume 没有 proof、completion、service 或 authorized-at 参数，防止调用方在恢复时重新选择这些值。Prepare 重试使用原值；proof 文件要求有界 regular non-symlink。

TOML group 为 `[cluster.migration_serving_release]`，对应 `plan_file`、`destination_dirs`、`timeout`，prepare 另有 `service`、`completion_directory`、`proof_file`、`authorized_at`。action 仍是命令的 `prepare|resume`，不由配置自动发起。示例：

```toml
[cluster.migration_serving_release]
plan_file = "/srv/compactfs-xfs/disk2/owned-rollout/serving-release-plan.json"
destination_dirs = "/srv/compactfs-xfs/disk2/owned-rollout/destination-dirs.json"
timeout = "2m"
service = "meta"
completion_directory = "/srv/compactfs-xfs/disk2/owned-rollout/authority/meta-1"
proof_file = "/srv/compactfs-xfs/disk2/owned-rollout/original-verified-proof.bin"
authorized_at = "2026-12-04T00:00:00Z"
```

## 验证结果

| 检查 | 结果 | 证据/Wall |
| --- | --- | --- |
| Authority plan/I/O 边界 | PASS，纳入普通及 race | 8 顶层测试、34 个声明场景；见独立测试源码和机器记录 |
| CLI 参数/TOML、symlink/超限拒绝、实际 prepare/resume 摘要 | PASS，纳入普通及 race | 2 个新增测试及真实 Meta 夹具 |
| 实际三 Meta + 三 RF3 Data | 普通/race PASS | 两组 child logs/plan/complete/三份 grant 哈希 |
| 实际三 AuthServer.Run | 普通/race PASS | 两组 child logs/plan/complete/三份 grant 哈希 |
| 受影响四包普通 | PASS / exit 0 | 100.538221 s；完整命令/日志 SHA 见机器记录 |
| 受影响四包 race | PASS / exit 0 | 193.602661 s；完整命令/日志 SHA 见机器记录 |
| `go test ./...` | PASS / exit 0 | 114.506990 s；完整命令/日志 SHA 见机器记录 |
| `go vet ./...` | PASS / exit 0 | 1.615329 s；完整命令/日志 SHA 见机器记录 |
| `go build -trimpath -o bin/compactfs .` | PASS / exit 0 | 3.972026 s；完整命令/日志 SHA 见机器记录 |

受影响四包为 `./fs/cluster/authority ./cmd/auth ./cmd/server ./cmd/cluster`，普通/race 均使用 `-count=1` 和保留实际父测试 ELF 的 exec wrapper。实际产品夹具通过两个 opt-in root 环境变量在这两轮启用；全仓轮不启用它们，部分包复用 Go cache。普通测试/构建为 `CGO_ENABLED=0 GOWORK=off`，race 为 `CGO_ENABLED=1 GOWORK=off`，TMPDIR 为短路径 `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`。只在拥有的 disk2 隔离目录写测试数据；未触碰 `/data1`、用户服务或 engine2 worktree，后者只读复核仍 clean `7dd4e39d`。

实际进程测试已覆盖：Prepare 后无 grant；原 leader 经旧单成员 publisher 取得与 plan 字节完全相同的一份授权，其他成员 Gate 仍 held；leader 完成原真实业务，随后 Resume 补齐其余成员；原 proof SHA、固定时间、completion 和整个 plan/三份 grant 字节不变。真实重选主、继续业务、少数派拒绝和冷恢复后再次 Resume，仍逐字节相同。Meta 使用新 CLI prepare/resume 正路径和 API exact retry，Auth 使用 API。原 RF3/全读回、source fencing/旧 writer、Auth 签名代数/撤销、v1/effects 行为及全部进程 join/端口重绑断言保留。proof 是明确的 operator fixture，不是已执行全员证明验证。

独立 I/O 故障测试委托真实文件操作，在 plan 发布后目录 Sync 失败、第二份 grant 发布失败、grant/complete Sync 失败和取消窗口保留可见状态；错误返回零结果，再以原 intent 成功恢复。全员已有授权冲突先预检，不提前发布新 grant；保留历史 Complete，不选择新 follower completion。schema/nested tamper 用重算 outer SHA 避免浅层 digest 拒绝遮住真实绑定检查。新增三成员 `a/a-/a/b` 反例覆盖全部祖孙路径检查；此缺陷在首次执行前静态发现并修复，不虚构旧源运行 FAIL。本功能队列五条 Go 门禁首次执行均 exit 0；此前功能的原失败仍保留于各自报告。

独立资源复核确认四组共 26 次产品子进程启动的日志全部 PASS，按组去重共 30 次产品端口重新 bind/close 成功；检查时 `/proc` 无本轮所属进程。再次读回四个 plan/complete 和 12 份授权，验证原 proof SHA、时间、completion 和授权字节绑定。原始带身份/配置日志、proof 和测试数据留私有隔离目录，公开机器记录只含摘要与哈希引用。源码与 source manifest 的独立只读复核无阻断项；单元测试作者对自己测试的阅读不冒充独立测试审查。

这些结果是同宿主真实多进程及本地 I/O 故障机制证据，不是物理掉电、跨机或性能资格。所有 API/CLI 失败都可能保留已持久化的 partial 副作用；不能从错误推断零业务。

## 尚未闭合

本步独立 consumer 不修复原 `cmd/cluster/migration_rollout.go:1537` 的 `HashiCorp target readback changed after confirm`，不让 v6 coordinator 自动采用新 plan，不从当前 capture/effects 自动构造或验证全员 transition proof。全员/follower 的 bound native/durable 证据、完整 held/control 历史、verified transition consumer、freshly fenced post-start rollback、真实 operator drain/fence/跨服务 handoff 仍 OPEN。不得称完整 weighted→HashiCorp 生产切换完成。

本步没有性能矩阵、吞吐或时延提速结论。正式 old/new 和历史性能差距、RAID/EC 在线故障及重建期间写入、direct/session 剩余门禁、保持“确认即持久”边界的 group commit、跨物理机与实际掉电资格仍 OPEN。同宿主 loopback 多进程和故障注入不能代替这些资格；后续每个独立性能矩阵最多 1,000,000 文件对象/操作记录。
