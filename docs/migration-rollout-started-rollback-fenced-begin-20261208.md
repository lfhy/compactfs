# started-rollback fence+Begin owner barrier（2026-12-08）

## 结论

真实产品 ELF 的 `started-rollback-prepare` 现在在同一次 Meta `Files.Quiesce` barrier 内完成四件事：

1. 采集 callback-scoped owner evidence；
2. 安装 target-owned migration fence（source cut 由服务端在稳定 leader cut 上采样）；
3. Begin 精确 operation token；
4. 用同一 barrier 内的 evidence 生成 owner proof，并在本地持久化 owner proof 与
   `owner_drained` checkpoint。

随后独立 `started-rollback-owner-proof` 进程离线重放同一 proof/evidence/checkpoint，不再要求已退役的
serving generation 二次 drain。

本轮真实探针（同宿主 loopback，见下方环境边界）：

```text
ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/probe11-kvc9lj
operation=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
checkpoint=owner_drained
proof=8c0274d3e1ac401a2ecd01d518938bbac09a0e883485420f324e90032e683000
PASS TestMetaInitializationTransitionProductRolloutProcesses 9.24s
```

## 本轮修复的三个真实缺陷

### 1. fence+Begin 响应缺少 in-barrier evidence

`MigrationOwnerDrainSession.execute` 在 `BeginFence` 之前采样 `cfg.Proof`，但旧的
`BeginFence` 结果路径只校验 fence/operation，没有把 evidence 写回
`MigrationAdminResult.Quiesced/ProofVersion/QuiesceEvidence`。于是 prepare 在
`PrepareStartedRollbackOwnerProof` 报
`owner proof response lacks bounded canonical evidence`，尽管 fence 和 token 都已经持久。

现在 fence+Begin 的返回值携带同一 barrier 内采样的 evidence；`Proof` 请求路径也用相同规则。

### 2. evidence 是 struct 字段序 JSON，不是 canonical JSON

Meta/Auth 的 `Proof` 回调是 `json.Marshal(QuiesceProof)`，字段顺序按 Go 结构体声明；
而 retention 的 `isValidMigrationEvidence` 要求“解码后再编码”的字节完全相等，即 key 排序的
canonical JSON。两者不一致，真实 evidence 被当成非法输入拒绝。

修复：

- 新增 `canonicalMigrationOwnerEvidence`：barrier 内一次规范化（key 递归排序、`UseNumber`
  保留数字字面量、拒绝重复 key、限制大小、仍要求顶层对象），之后才哈希与持久化；
- `isValidMigrationEvidence` 同样改用 `UseNumber`，避免大整数在 canonical 复核中被
  float64 改写。

配套单测：

- `TestCanonicalMigrationOwnerEvidenceSortsStructFieldOrder`
- `TestCanonicalMigrationOwnerEvidenceRejectsInvalidInput`
- `TestMetaMigrationFenceBeginRouteRetainsBarrierEvidence`（真实 handler + registry + JSON round trip）

### 3. prepare 没有发布 owner proof 信封

`PrepareStartedRollbackArtifacts` 计算 owner proof、写 evidence、推进 checkpoint，却没有把
owner proof 信封写到 `--started-rollback-owner-proof`。现在顺序是：

```text
evidence (byte-identical, no-replace)
  → owner proof envelope (no-replace)
  → owner_drained checkpoint (binds proof digest)
```

先 proof 后 checkpoint：中途崩溃只会留下“有 proof、无 owner_drained checkpoint”，恢复路径按
fail closed 拒绝，不会出现“checkpoint 引用了不存在的 proof”。

## 未闭合项（不得当作已完成）

- fence 与 Begin 仍是 Authority 内两条 consensus command（`InstallMigrationFence`、
  `BeginMigrationOperation`）。进程在两者之间被 SIGKILL 会留下“fence 已安装、无 token”
  窗口；serving generation 已退役后重试 owner Begin 仍可能失败。需要单条 Raft command 或
  restart-safe 的 fence-aware operation recovery。
- target stop→quarantine→End 的完整真实生命周期未覆盖：当前 monolithic target/Authority
  fixture 停止全部 target 会同时移除 End 需要的 Authority quorum。
- 同宿主 loopback、单机多进程；不是跨物理机、掉电或正式性能资格。

## 复现

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
root=$(mktemp -d /srv/compactfs-xfs/disk4/cpfs-goal-20261208/probe-XXXXXX)
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=$root \
COMPACTFS_META_STARTED_ROLLBACK_PREPARE=1 \
CGO_ENABLED=0 GOWORK=off \
go test ./cmd/server -run TestMetaInitializationTransitionProductRolloutProcesses -count=1 -v -timeout 20m
```

