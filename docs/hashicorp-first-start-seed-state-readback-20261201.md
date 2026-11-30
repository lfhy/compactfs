# HashiCorp 首启 seed 状态复核（2026-12-01）

`HashiCorpFirstStartRestore` 的 `SeedStateSHA256` 之前只绑定离线 seed inventory。成员目录写入后、`Node.Start` 打开之前，如果本地 `raft.db` 或其他 seed 文件被替换，sidecar、receipt、hold 仍可能全部通过。

现在 `Authority.validateHashiCorpFirstStartRestoreRuntime` 在运行时根目录存在首启 sidecar 且 `hashicorp/bootstrap-state.json` 仍为 `initializing` 时，定位当前 `NodeID` 的 target member，调用已有只读 seed inspector。它检查 `engine-identity.json`、`raft.db`、bootstrap marker、snapshots、静态成员配置及各组件 SHA-256，并要求组合 `StateSHA256` 等于 sidecar 的 `SeedStateSHA256`。任一缺失、替换或 digest 漂移都会在启动前返回 `ErrMigrationMismatch`。

bootstrap 已经是 `complete` 时跳过历史 seed digest 复核，继续执行 receipt/target/hold 的静态绑定；这是必要的 phase split，因为首次激活后合法 journal 追加和重新选主会改变 `raft.db`。该修复只提供本机 pre-Start tamper gate，不导入 native participant、不转换 weighted WAL，也不提供 operator drain/fence、跨物理机或掉电资格。

回归 `TestHashiCorpFirstStartRestoreRuntimeRejectsSeedStateDrift` 使用真实 fresh snapshot state，确认完整 initializing seed 可通过、篡改 `raft.db` 后被拒绝；既有 completed-state 和首启进程回归继续通过。
