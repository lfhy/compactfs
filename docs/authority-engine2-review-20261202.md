# Authority engine2 worktree 只读审查（2026-12-02）

## 状态

- `/root/compactfs-authority-engine2`：分支 `feat/authority-hashicorp-engine`，
  HEAD `7dd4e39d`，基于 `ed574fa`，工作树完全干净（无未提交/未跟踪文件）。
- 两个提交：
  - `caa53dd5 feat(authority): run authority on hashicorp raft cluster`
  - `7dd4e39d docs(authority): document hashicorp raft cluster runtime`
- 相对基点 42 个文件、约 +5320/−154；其中 35 个路径在主仓库基点之后也被
  大量修改。主仓库当前已有更完整的 HashiCorp 运行时、迁移门禁和崩溃恢复修复。

## 接线完成度

已有实现：engine identity、`Authority.Open` marker 门禁、`StartHashiCorpRaft`、
FSM Apply/snapshot、mTLS transport、migration manifest schema/校验。

仍未接生产：

- Meta 仍只调用 `StartWeightedRaft`；Auth 同样是 weighted。
- 没有 CLI/TOML 选择 `consensus.engine=hashicorp-raft`。
- 生产本地 snapshot、离线 restore、WAL compaction 仍只允许 weighted。
- mTLS 代码完整，但生产没有证书加载、pin 和 `SecureTransport` 构造路径。
- migration manifest 只能验证“已经完成迁移”的证据；规划函数使用未导出类型，
  没有 executor、CLI、WAL/native 转换或回滚演练。

因此 engine2 是较早原型。**没有可安全直接 cherry-pick 的提交**：运行时提交在
当前主仓库上大范围冲突且会回退成熟实现；文档提交描述的状态也已落后。

## 本轮验证

- `go test -run '^$' ./...`：通过（全仓可编译）。
- `go test ./fs/cluster/authority ./utils/hashicorpraft`：通过。
- `go vet` 两个目标包：通过。
- 未运行 race、跨机或掉电门禁；三进程测试仍是同宿主 loopback 证据。

## 建议的下一步

从主仓库继续，不再以 engine2 作为候选。先做只读的切换预检/收据入口（复用现有
`NewAuthorityConversionReceipt`、target inventory、bundle 校验），再独立实现离线
native/WAL 转换 executor、operator drain/fence/rollback，最后才是跨机与掉电资格。

