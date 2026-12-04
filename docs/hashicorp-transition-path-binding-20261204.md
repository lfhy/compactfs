# HashiCorp state8 路径绑定与恢复拒绝（2026-12-04）

本步修复了 state8 初始化转换在 activation intent 落盘前崩溃时的配置替换缺口。此前 `ConfigSHA256` 只覆盖 source image、intent/proof/plan 输出、target endpoints、RPC 身份和 source artifact；恢复协调器可能在重启后读取替换的 target manifest、inventory、receipt、seed、restore bundle 或 source-membership 路径。

`migrationInitializationTransitionConfigDigest` 现在使用版本 2，并把所有 state8 恢复会读取或回滚会写入的静态路径纳入 canonical digest：state、Authority/native 根与证据、target manifest/inventory/rollback inventory、conversion receipt、first-start bundle/seed、source membership、target quarantine，以及 Authority destination/quarantine/target-state 三个 per-member map。`Step` 初次写 state8 同时持久化 `ConfigDigestVersion=2`；恢复先校验版本、路径和 digest，再读取 source 或执行 RPC、artifact publish、activation intent。

边界测试覆盖 14 个替换场景（11 个静态路径和 3 张 map），要求 digest 改变并在任何文件写入前返回 `ErrMigrationRolloutState`；原 state 字节保持不变。另有兼容测试确认没有 `config_digest_version` 的旧 state8 fail closed。旧 state1..7 不受影响；已经写出的旧 state8 没有原始 v2 路径绑定，不能安全推导迁移值，因此不做静默重绑或自动升级，必须在确认外部状态后重新准备 rollout。`started`、`release_pending` 和 `serve` 的 rollback 仍保持原有 fail-closed 边界。

这是一项本机崩溃恢复和输入绑定修复，不是跨物理机、掉电或正式性能资格。它不改变卷格式、Raft/RPC/proof/intent 文件版本、Lease/Fencing 确认边界或 weighted 默认 engine。

## 验证

- `CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1`：PASS，43.853s。
- `CGO_ENABLED=1 GOWORK=off go test -race ./cmd/cluster -count=1`：PASS，203.247s。
- `CGO_ENABLED=0 GOWORK=off go test ./...`：PASS；`cmd/cluster` 42.359s，`cmd/server` 37.261s。
- `CGO_ENABLED=0 GOWORK=off go vet ./...`：PASS。
- `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .`：PASS。

测试 fixture 只使用隔离临时目录和显式 bounded artifact；没有写 `/data1`，没有停止用户服务，也没有修改 `/root/compactfs-authority-engine2`。
