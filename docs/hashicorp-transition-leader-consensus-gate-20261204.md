# HashiCorp 首启 transition leader 共识引擎门禁（2026-12-04）

首启 transition 在采集 whole proof 前会读取每个 target member 的 authenticated migration status。此前只校验 cluster、node、peer、incarnation、epoch、term 和 leader readiness；错误的 weighted/paired endpoint 可能先通过 hint，再由后续 RPC 或 proof 阶段失败。

现在 `initializationTransitionLeaderHint` 要求 status 的 `Consensus` 精确为 `hashicorp-raft`，并保留原有身份、term、Leader/Follower 和 ready/active/voting-ready/pending 检查。错误 engine 在任何 proof/capture 写入前返回 `ErrMigrationRolloutProof`。不改变 RPC、状态文件、Raft/WAL、卷格式或确认边界。

验证覆盖状态 helper 的 HashiCorp 正例、weighted/空 consensus 和 foreign incarnation 负例；随后受影响 cmd/cluster、race、全仓 test/vet 和纯 Go build 作为提交门禁。该门禁是本机 fail-fast 证据，不替代真实产品 ELF rollout、跨物理机、operator fence 或物理掉电资格。
