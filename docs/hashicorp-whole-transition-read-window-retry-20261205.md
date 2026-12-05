# HashiCorp whole-transition read-window recovery（2026-12-05）

本步修复真实三 Meta/三 Data 初始化 transition 在恢复窗口中的两个误判：产品控制 RPC 可能在固定 leader 已选出、但 leader 仍短暂返回 `CodeUnavailable` 时失败；首末 leader 采集之间的真实 Raft read barrier 可能只追加 barrier 日志，导致本地 retained history 的计数和摘要变化。两者都不能通过换 leader、重跑整轮采集或放宽业务证据解决。

## 实现边界

`wholeProductRPC` 现在对同一个 endpoint、同一个请求和同一个连接，只重试明确的 `CodeUnavailable`，最多 `HashiCorpInitializationTransitionMaxMemberAttempts`（32）次，退避 25ms 起、250ms 封顶并服从 context 取消。成功响应才进入预算计费和解码；坏响应、认证/冲突/内部错误、预算失败和非明确不可用错误立即返回，错误结果仍返回零证据。重试不换 leader、不重新建立整轮采集窗口，也不改变 RPC、卷、WAL、snapshot 或确认边界。

`compareWholeLeaderWindow` 仍要求 owner、binding、application cut、初始化 tail、domains、seed tree，以及 seed identity/producer/source/metadata/state、term、command/configuration/noop 计数完全一致。只允许 `Through`、`LogCount`、`Barriers` 同步单调增加的 barrier-only suffix；`LogsSHA256` 可随该本地 barrier 变化。任何 command、configuration、noop 或不一致计数都会 fail closed 为 `ErrNotReady`。

## 验证

- `TestWholeProductRPCRetryReusesFixedRequestOnUnavailable` 覆盖两次明确不可用后成功；`TestWholeProductRPCRetryStopsOnDefiniteErrorAndCancellation` 覆盖确定性错误和取消均只调用一次且不泄露部分字节。
- `TestCompareWholeLeaderWindowBindsSeedHistoryAndTree` 覆盖 seed command、seed tree、barrier-only 以及 barrier+command 四种窗口。
- 真实流程命令：

  ```text
  COMPACTFS_META_INITIALIZATION_ROLLOUT_ROOT=/srv/compactfs-xfs/disk2/agent-transition-fixed5-20261205 \
    CGO_ENABLED=0 GOWORK=off go test ./cmd/server \
    -run '^TestMetaInitializationTransitionRolloutProcesses$' -count=1 -v
  ```

  真实三 Meta/三 RF3 Data 子进程完成 prepared、stop/fence、actual start、activation、authenticated whole readback、release_pending 和 serving；少数派 remote session refusal 负控也保留。测试通过，约 8.9s。证据是同宿主 Linux loopback 多进程，不是跨物理机、物理掉电或正式性能资格。
- 提交前门禁：`CGO_ENABLED=0 GOWORK=off go test ./...`、`CGO_ENABLED=0 GOWORK=off go vet ./...`、`CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` 和 `CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -count=1` 均通过；race authority 包耗时约 170s。

本步没有新增 RPC 方法、CLI/TOML 开关或持久格式版本，也没有接通 serving grant、operator drain/fence、WAL/native conversion、跨目录事务、跨主机或掉电保证；这些仍由后续 coordinator/executor 步骤负责。
