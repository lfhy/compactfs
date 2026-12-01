# Stop/Fence resume 的 sidecar 全量预检（2026-12-01）

## 问题

first-start rollout 在 `ready` 阶段会执行 `validateHashiCorpFirstStartPreflight`：
加载并校验 conversion receipt、native manifest 摘要、initializing seed inventory、每个
成员的 restore sidecar 与整份 restore bundle。

但进程在外部命令之前崩溃、以 `stopping` 或 `fencing` 持久意图重启时，恢复分支只做了：

- bundle 字节与 state 的绑定（`validateBundleForState`，含 `validateStateConfig`
  对 bundle/seed 摘要的重算）；
- HashiCorp source state 与 source membership 校验。

它没有再执行 first-start 全量预检。因此 receipt 被替换、某个成员 sidecar 被删除或
member 集合漂移这类只被完整预检覆盖的变化，仍可能让重启后的 Stop/Fence 外部命令
在陈旧证据下执行。bundle 与 seed 摘要本身仍在 `validateStateConfig` 中复核，缺口
是 receipt/native manifest/逐成员 sidecar 这一层。

## 修复

新增 `validateExternalCommandPreflight(authorityManifest)`，统一执行：

1. `validateHashiCorpTargetSourceState`（source engine/cut 与目标的静态绑定）；
2. `validateHashiCorpSourceMembership`（固定 source membership）；
3. 当 first-start 配置存在时，执行 `validateHashiCorpFirstStartPreflight`
   （receipt、native manifest、seed inventory、逐成员 restore sidecar、restore
   bundle 与 target state 目录的完整校验）。

`ready` 首次进入、`stopping` 恢复、`fencing` 恢复三条路径都走同一函数。任一侧车
缺失、漂移或 symlink/非普通文件都在外部 Stop/Fence 之前 fail closed，不会先停服
再发现证据无效。

没有修改 hold/release 格式、rollout state 格式、外部命令契约或 Node.Start 行为。

## 测试

新增 `TestMigrationRolloutExternalCommandPreflightRequiresFirstStartEvidence`：
first-start 配置存在但 receipt/bundle/seed 缺失时，该预检返回
`ErrMigrationRollout`，不允许执行外部命令。既有
`TestMigrationRolloutResumesStoppingIntent`、fencing 恢复相关用例及 first-start
hold/activation 用例继续通过。

`CGO_ENABLED=0 GOWORK=off go test ./cmd/cluster -count=1` 与 race 门禁见提交记录。

边界：这是本地 coordinator 的证据；product-ELF rollout、start 后的回滚路径、
加权 WAL/native 转换、跨机与物理掉电仍未完成。

