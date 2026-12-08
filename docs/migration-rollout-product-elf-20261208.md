# 生产 ELF 驱动 Meta first-start → HashiCorp 完整转换（2026-12-08）

源码基线 `acf644e9`（产品代码未变；本步只新增测试与文档）。用于驱动的产品 ELF：

```text
/root/compactfs/bin/compactfs
sha256 4b30781d1fd35f10e9ab948fcc169c88a6a5aca73f22c24f4d8193db4a77363b
```

测试数据根：`/srv/compactfs-xfs/disk4/cpfs-goal-20261208/`，不是 `/data1`。

## 之前缺什么

`cmd/server/initialization_transition_rollout_process_linux_test.go` 已经在独立
OS 进程里执行 `MigrationRollout.Step`，但那个进程是 **test helper**：它把
`MigrationRolloutConfig` 用 JSON 从 stdin 灌进 `cr.NewMigrationRollout`。也就是说，
状态机、durable state 和真实服务都是真的，但“操作员通过产品 CLI 执行转换”这一步仍
没有证据。`server migration-rollout step` 的 flag/TOML 组装从未被真实二进制跑过。

## 本步实现

新增 opt-in 测试：

```text
TestMetaInitializationTransitionProductRolloutProcesses
```

由 `CPFS_META_ROLLOUT_PRODUCT_BINARY` 指向已构建的当前 ELF。测试仍复用原来的真实
fixture：三 Meta + 三 RF3 Data、真实 weighted source/bundle、真实 TLS、真实外部
`stop/fence/start/confirm` 命令进程和 parent-owned 产品生命周期。只把每个 Step 的
执行者换成产品 ELF：

```text
compactfs server migration-rollout step \
  --authority-service=meta \
  --state=... --authority-source=... --native-manifest=... \
  --meta-quiesce-evidence=... --native-drain-evidence=... \
  --hashicorp-target-manifest=... --hashicorp-target-inventory=... \
  --hashicorp-first-start-restore-bundle=... \
  --hashicorp-first-start-seed-inventory=... \
  --hashicorp-first-start-serving-hold=true \
  --hashicorp-first-start-serving-history=true \
  --hashicorp-target-state-dirs=... \
  --hashicorp-authority-destination-dirs=... \
  --hashicorp-authority-quarantine-dirs=... \
  --hashicorp-source-membership=... \
  --hashicorp-target-quarantine=... \
  --hashicorp-initialization-transition=true \
  --hashicorp-initialization-source-image=... \
  --hashicorp-activation-intent=... \
  --hashicorp-initialization-proof=... \
  --hashicorp-serving-release-plan=... \
  --hashicorp-initialization-endpoints=... \
  --hashicorp-initialization-admin-config=... \
  --destination-engine=hashicorp-raft --destination-version=2 \
  --stop-command='["<test-elf>","-test.run=...","--","stop"]' \
  --fence-command=... --start-command=... --confirm-command=... \
  --timeout=45s
```

CLI 输入映射写在测试目录的 `product-cli-inputs/`：

- `target-state-dirs.json`、`authority-destination-dirs.json`、
  `authority-quarantine-dirs.json`、`initialization-endpoints.json` 用 canonical JSON；
- `initialization-admin-config.json` 是从 fixture identity 派生的 `role=admin`
  文件，只交给 CLI 做认证 RPC；密钥不写 runtime 记录；
- 五个 lifecycle command 以 JSON argv 内联，和 TOML 语义一致。

`metaInitializationCoordinatorRecord` 新增 `driver` 字段，明确区分
`test-helper` 与 `product-elf`。产品模式下，每个 Step 都是独立可执行进程；测试
读取它的 stdout JSON，核对 `action=step`、`done`、`exists` 和持久 phase，再继续。

## 实测

```text
TMPDIR=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/tmp \
COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk4/cpfs-goal-20261208/meta-product-rollout-root \
CPFS_META_ROLLOUT_PRODUCT_BINARY=/root/compactfs/bin/compactfs \
CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
  -run '^TestMetaInitializationTransitionProductRolloutProcesses$' \
  -count=1 -v -timeout=20m
--- PASS (8.76s)
```

证据目录
`meta-initialization-rollout-4027111534/`：

```text
public_step_stages:
prepared, fencing, starting, target_confirming, target_confirming,
release_pending, serving, serving, serving
coordinator drivers: 9 × product-elf, exit_kind=clean, executable=bin/compactfs
external_lifecycle_calls: stop, fence, start, confirm
```

九个 Step 全部由 `/root/compactfs/bin/compactfs` 执行；状态机持久 phase 依次到
`serving`，且 `done=true` 时 proof v5 保留。`activation()` 和 `pending()` 里的
只读 `Status` 仍在测试进程内调用 `cr.NewMigrationRollout(...).Status()`，不写状态；
所有变更 Step 都经过产品 CLI。

同一 fixture 的 test-helper lane 也重跑通过（8.80s），证明这是“换执行者”，不是
放宽断言。

## 边界（不得外推）

- 同宿主、loopback、真实本地文件系统；不是跨物理机、掉电或正式性能证据。
- source 仍是真实 weighted/native helper，selected-service quiesce 与 stopped-source
  native drain 是显式 fixture；不是完整生产 operator drain、source 产品 supervisor
  或 source 管理面认证。
- 只覆盖 Meta service 的 first-start → HashiCorp `step` 完整转换与 rollback 前状态；
  Auth service、真实旧/新服务停机编排和跨机网络仍 OPEN。
- `started-rollback` 的 prepare→owner→target→quarantine→End 真实产品 CLI 生命周期
  仍未在本步内完成；下一步基于本步产生的 receipt/inventory 继续。

