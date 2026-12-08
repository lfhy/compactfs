# fence+hold 与 owner evidence 的原子持久化（2026-12-08）

## 结论

Meta/Auth owner barrier 在安装 target-owned fence 前采样的 canonical owner evidence，现在与
fence、operation token 一起进入**同一条 versioned 共识命令**，并在 control marker、weighted
local snapshot 和 engine-neutral snapshot image 中按各自格式版本持久化。

因此，“v2 fence+hold 已提交，但 Begin 响应在到达协调器前丢失”这一窗口不再需要活跃的
serving generation 重新 drain：Meta 的 `authority.migration.fence.begin` 在 generation 已退役时，
从 durable record 精确读回同一 fence、operation 和 byte-identical evidence；若该 hold 从未
携带 evidence，则 fail closed，不会用 status、TTL 或新样本伪造 proof。

这里的证据是**同一宿主多进程 loopback** 的真实 Authority 测试；仍不是跨物理机、掉电或正式
性能资格。

## 为什么需要它

`d1ab2859` 让 `Files.Quiesce` 在同一 barrier 内采样 evidence 并安装 fence；`15628885` 把
install 与 hold 合并成一条 v2 命令，消除了“fence 已持久、token 未持久”的窗口。但 fence 一旦
提交，serving Meta generation 就被退役；如果进程没有崩溃、只是 Begin 的 RPC 响应丢失，重试
既不能重新进入 `Files.Quiesce` 采样 evidence，也不能让新的 drain 取代原始 barrier 的 proof。

把 evidence 放进同一条命令（而不是 Begin 成功后的旁路写入）同时解决两个问题：

- 崩溃只会留下“完整 fence+token+evidence”或“完全没有”的两种状态；
- 重试读取的是原始 drain barrier 的 proof，后续样本无法覆盖它。

## 格式与版本

| 对象 | 旧版本 | 本步版本 | 规则 |
| --- | --- | --- | --- |
| `migrationFenceCommand` | v1 install/clear；v2 install+hold | v3 install+hold+evidence | v3 必须有 fence token 与 bounded canonical evidence；v1/v2 字节与语义不变，v2 不允许 evidence 字段 |
| migration control marker | v1 | v2 | v2 只用于 install 且 evidence 非空；v1 必须没有 evidence；clear 只能是 v1 |
| CPFSAIM1 neutral image | v1 legacy；v2 fence | v3 fence+evidence | v3 必须带 fence 与 control evidence；v2 不允许 evidence |
| CPFSAUS1 weighted local snapshot | v1 legacy；v2 journal；v3 fence | v4 fence+evidence | v4 必须带 fence/control evidence；v3 不允许 evidence |

所有旧版本仍可解码并通过原有校验；新版本读取旧卷/旧快照不受影响。向旧二进制回退时，带
evidence 的记录/快照会因未知字段或未知版本 fail closed，而不会静默丢弃 proof。

## evidence 的不变量

`ValidateMigrationFenceEvidence` 强制：

- 非空、非 `null`、合法 JSON、顶层为对象；
- 不超过 64 KiB（独立于任何租约/超时）；
- 拒绝重复 key；
- 必须是 canonical JSON（key 排序、无多余空白；数字保留字面形式，与
  `cmd/cluster` 捕获时的 canonicalizer 一致）。

## 接口

- `FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, evidence)`：无 fence 时一条
  v3 proposal 同时发布 source cut、token 与 evidence；已有同 identity fence 时经 fenced-cut
  barrier 精确重试；已有 token 但无 evidence 时只允许用首次 proof 升级，已有 proof 不会被
  后续样本替换。
- `Authority.MigrationOperationEvidence(operation)`：校验 migration ID/token/immutable fence
  digest 后返回 durable evidence；缺失返回 `ErrMigrationEvidenceUnavailable`。
- `Authority.MigrationFencedOperation(migrationID, token)`：恢复路径一次读回 fence/operation/
  evidence。
- `MigrationOperationForFence(fence)`：从带 token 的 fence 重建 immutable operation。
- Owner session/registry `BeginFence` 回调新增 evidence 参数；响应必须携带 durable evidence，
  否则 session fail closed。
- Meta `authority.migration.fence.begin` 在 `ErrMigrationOwnerDrainGenerationNotFound` 时走
  `metaDurableFenceBegin`，校验模板 identity 后返回 durable result。

本地 bbolt 读回不需要新的 quorum：fence+hold+evidence 是单条原子日志 entry，identity 不可变；
落后 follower 只可能“没有该 entry”，不可能返回半个 proof。

## 验证

- `fs/cluster/authority`：evidence validator 正反例（null/数组/重复 key/空白/未排序/超限/
  trailing）；v3 命令、control marker v2、CPFSAIM1 v3、CPFSAUS1 v4 round-trip；token-only hold
  拒绝伪造 evidence，并允许一次精确升级；snapshot 保留同一 evidence 字节。
- `cmd/server`：真实单节点 weighted Authority 上 fence+hold+evidence 后，
  `metaDurableFenceBegin` 返回同一 fence/operation/evidence；错误 token 与不同 fence identity
  均拒绝。
- `cmd/cluster`：session 把 barrier evidence 传入 BeginFence，并要求响应返回同一 durable proof。
- 真实产品 ELF started-rollback prepare（同宿主 loopback，产品二进制 SHA-256 前缀
  `d08a4d77f4e33d75`）：

```text
ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/probe13-LaAnZk
operation=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
cut=35 term=4 checkpoint=owner_drained
proof=e4511c63d15558397b5acb3d8f6aff95bb740fe3119b68a52761a8d73c7f3773
PASS TestMetaInitializationTransitionProductRolloutProcesses 9.87s
```

端到端命令：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
root=$(mktemp -d /srv/compactfs-xfs/disk4/cpfs-goal-20261208/probe-XXXXXX)
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=$root \
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run TestMetaInitializationTransitionProductRolloutProcesses -count=1 -v -timeout 20m
```

## 仍未闭合

- 完整 started-rollback target stop→quarantine→End 真实生命周期；
- 跨物理机、物理掉电；
- 正式性能资格。

同宿主 loopback 多进程、单元测试和快照 round-trip 不能冒充以上结论。
