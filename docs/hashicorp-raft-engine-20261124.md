# 版本化 HashiCorp Raft 适配器（2026-11-24）

## 结论

新增 `utils/hashicorpraft`，为 HashiCorp Raft v1.8.0 提供独立、版本化、fail-closed
的单组静态 voter 适配层。它复用前一提交已落地的纯 Go bbolt
[`utils/raftstore`](../utils/raftstore/AGENTS.md)，并复用上游文件 snapshot store、
TCP transport 与 Raft 状态机。

本提交只交付**尚未接入生产 Authority/Meta 的引擎原语**。生产 Meta/Auth 仍使用
现有 `utils/raft` weighted 引擎；本包不读取、转换或迁移旧 journal，也没有改变
当前集群启动路径。

后续最小切片已给 Authority 根目录增加 canonical engine marker，并让本包
`EnsureIdentity` 与 Authority 双向拒绝同目录状态；HashiCorp 仍没有 Authority FSM、
认证 transport 或生产 opt-in。见 [Authority engine 目录门禁](authority-engine-ownership-20261124.md)。

## 持久身份与打开边界

每次 `Open` 绑定同目录的 `engine-identity.json` 与以下状态：

- `engine=hashicorp-raft-v1`
- `format_version=2`
- 精确的 `cluster_id`、`node_id`、`peer_node_id`、`incarnation`、
  `epoch`、`group_id`、`generation`
- 静态 voter 配置的 SHA-256

`node_id` 必须不同于 `peer_node_id`，epoch 与 generation 必须非零。成员摘要由包内
根据 `Options.Members` 计算：按 server ID 排序后，对 suffrage、ID、address 的
确定性 JSON 取 SHA-256；调用方不能自行提供摘要。重开必须精确匹配全部字段。同一
目录中的 generation 不能回退；跨目录的全局单调递增仍需后续持久迁移 manifest 或
认证 transport 保证。

首次创建在 Linux 目录 `flock` 下写同目录临时文件，调用文件 `fsync` 后用
`link(2)` 原子发布，再同步父目录。marker 不能覆盖；未知字段、尾随 JSON、
symlink/非普通文件、未知 engine/format 或身份不匹配均拒绝。format v1 可由
`LoadIdentity` 读取用于诊断，但 `EnsureIdentity`/`Open` 返回 `ErrIdentityLegacy`，
不会原地升级。目录已有 `raft.db`/`snapshots/`/`bootstrap-state.json` 但缺
identity marker 时同样 fail closed，避免把旧状态误认作新引擎。

目录锁目前只有 Linux 实现；其他平台显式拒绝，而不是退化成进程内锁。

## Bootstrap 完成围栏与半失败恢复

同目录新增独立、原子的 `bootstrap-state.json`，显式记录与 identity 相同的
engine、format、cluster、node、peer、incarnation、epoch、group、generation、
configuration digest 与 `initializing` / `complete` 状态。文件使用同目录 temp、
文件 `fsync`、`rename` 和目录 `fsync` 发布，不依赖 bbolt 内部可见性。

启动协议为：

1. 缺 marker 且 Raft 无 term/log/snapshot 时，先发布 `initializing`，再调用上游
   `BootstrapCluster`；
2. 新 Raft 实例读取并核对持久配置与 `Options.Members` 完全一致后，才发布
   `complete`；
3. `complete` 要求 `CurrentTerm > 0` 且至少存在日志尾或 snapshot。只有 marker、
   但 bbolt term/log 与 snapshots 同时丢失时返回 `ErrBootstrapState`，绝不静默
   重新 bootstrap 成 term=1；
4. `initializing` 且仅有上游先写的 `CurrentTerm=1`、无日志/snapshot 时，这是
   `BootstrapCluster` 的已知半失败窗口；清零 term 后重新 bootstrap；
5. `initializing` 且已有 index=1 配置日志时，要求该日志确为配置类型、term=1，
   且配置逐成员匹配；`NewRaft` 再复核后才补写 `complete`；
6. 缺 marker 但存在 Raft 状态、未知/损坏 marker、身份不匹配或其他 term 与
   日志/snapshot 组合均 fail closed。

完全压缩后 `LastIndex` 可以为零，因此 `complete` 的接受条件是 term 持久存在且
日志尾或 snapshot 至少有一个；term 为空但只剩 snapshot 仍视为 `raft.db` 丢失，
避免把持久 term 回退到零后重新选举。

## 节点生命周期与静态成员

`Start` 拥有 bbolt store、TCP transport、文件 snapshot store 和单个上游
Raft 实例。全新 store 用 `BootstrapCluster` 固化 `Options.Members` 的静态
voter；`Open` 会复制成员切片。已有 store 不重复 bootstrap，并读取持久配置
逐成员核对。传给上游的 `LogStore` 会校验配置日志的成员摘要与 identity 完全
一致；`StoreLogs` 先验证整个 AppendEntries 批次，再原子委托写入，任一错误
配置或 deprecated add/remove peer 都会使整批不落盘。配置解码对上游 panic 型
helper 做 recover，并要求重新编码字节等于输入。上游 `NewRaft` 遇 `GetLog`
错误会 panic，因此启动前会扫描全部持久日志，拒绝历史错配置后跟最新正确配置
的绕过。它能拒绝不同成员集的跨组配置，但标准 `LogConfiguration` 不含
group/generation；同一成员集的不同组仍需要后续认证 transport/group fence
才能区分。动态 `AddVoter`/`RemoveServer`、TLS、ACL 和集群身份迁移不在当前
范围。

`Shutdown(ctx)`/`Close` 是单次、不可复用的关闭路径。等待超时只结束本次等待，
后台清理继续；之后 `Close` 等待同一完成信号。不存在关闭后重新启动同一
`Node` 的语义。

## 提交与读边界

- `Status` 返回 state/leader/term/last/commit/applied；`Ready` 只表示观察到
  leader 且本地 applied 追上已知 commit，不是线性一致读证明。
- `VerifyLeader` 要求新的 quorum 复核；`ReadBarrier` 提交上游 barrier 并等待
  前序日志 apply。
- `ProposeInTerm` 在入队前检查非零 expected term，并从实际 `raft.Log.Term`
  复核 apply 结果。上游没有 compare-and-append；已入队后 term 改变、leader
  丢失、调用方取消、Node lifecycle 关闭或 shutdown 放弃 apply 队列统一携带
  `ErrIndeterminate`，调用方必须使用幂等命令。`ErrRaftShutdown` 还会保留
  `ErrClosed` 分类。
- 上游 `ApplyFuture` 没有取消 API。`ProposeInTerm` 同时观察 Node lifecycle，
  因此关闭时可以及时返回；内部等待 `future.Error()` 的 goroutine 可能持续到
  future 完成或进程退出，Node 不能复用。
- Apply callback 返回 error 表示命令已经提交且本地 apply 已运行，但应用失败。
  Propose 同时返回 `ErrCommitted`、`ErrIndeterminate` 和原始错误，并携带真实
  index/term；日志不会回滚，调用方必须把该节点视为失败并关闭。

## Snapshot 取证格式

Adapter 不实现 Authority FSM；`Apply`、`Capture`、`Restore` 全部由调用方注入。
Capture 在上游 FSM snapshot 串行点运行，返回后复制 payload。每个持久 snapshot
包含显式 envelope：

```text
engine, format_version, payload_version=2,
cluster_id, producer_node_id,
peer_node_id, incarnation, epoch, group_id, generation,
configuration_sha256,
applied_index, applied_term, captured_unix,
payload_length, payload_sha256
```

producer node 是 snapshot 来源，允许不同于接收者；其 cluster、peer、
incarnation、epoch、group、generation 与静态配置摘要必须逐项等于本地 identity。
durable snapshot store 在发布或打开时还核对上游 snapshot metadata 的
configuration index 非零、配置摘要一致，以及 envelope index/term 与 Raft snapshot
metadata 一致；恢复时 FSM 再验证一次。截断、尾随字节、未知格式、错误长度/
checksum、回退或任一静态字段不匹配均拒绝。payload v1 没有 group/config 绑定，
显式返回 `ErrSnapshotIdentity`，不会静默恢复。

envelope、checksum、identity 与 regression 检查发生在调用应用 Restore 之前，
失败没有修改应用状态，因此仍可尝试更旧 snapshot。应用 Restore callback 返回
error 则视为可能已部分替换镜像：FSM 立即 poison，后续 Apply、Snapshot、Restore
以及 Node running 操作返回 `ErrFSMPoisoned`。启动恢复若所有可用 snapshot 都
失败，`NewRaft`/`Start` 直接失败，不会带着未知镜像运行。

文件 store 仍由上游拥有发布、retention 与目录 fsync。为了让发布前校验成为
完整边界，待写 snapshot 暂存在有界内存；默认 payload 上限 64 MiB、硬上限 16
GiB，header 上限 64 KiB。这不是大状态 Authority 镜像的容量证明。

## 真实测试

常规目标测试：

```text
CGO_ENABLED=0 GOWORK=off go test ./utils/hashicorpraft ./utils/raftstore -count=1 -timeout=180s
ok  github.com/lfhy/compactfs/utils/hashicorpraft  2.641s
ok  github.com/lfhy/compactfs/utils/raftstore      0.514s
```

race：

```text
CGO_ENABLED=1 GOWORK=off go test -race ./utils/hashicorpraft -count=1 -timeout=180s
ok  github.com/lfhy/compactfs/utils/hashicorpraft  4.844s
```

交叉构建：

```text
CGO_ENABLED=0 GOWORK=off GOOS=darwin  GOARCH=arm64 go build ./utils/hashicorpraft ./utils/raftstore
CGO_ENABLED=0 GOWORK=off GOOS=windows GOARCH=amd64 go build ./utils/hashicorpraft ./utils/raftstore
```

真实子进程覆盖：

- `TestHashicorpRaftThreeProcessFailoverAndCatchup`：同一 test binary 启动三个
  独立 Linux 子进程、独立目录和 loopback TCP 端口；
- 验证选主、`VerifyLeader`、`ReadBarrier`、错 term 拒绝、取消请求拒绝；
- 多数提交后读取三节点状态；
- 对真实 leader 子进程发送 `SIGKILL`，存活两节点选出更高 term leader 并提交
  新值；
- 原 leader 重开、追赶、恢复 commit/applied 与持久 term/log 水位；
- `TestHashicorpRaftLeaderSIGKILLSnapshotRecovery` 是**单节点**真实
  `SIGKILL` 测试：提交 16 KiB 数据、生成 durable snapshot、SIGKILL、删除应用
  本地状态后重开，强制从 snapshot Restore 并核对 index/term 与全部数据。它不
  冒充三进程 snapshot 安装故障矩阵。

确定性失败路径覆盖还包括：identity 摘要排序无关但绑定每个静态字段、v1 identity
只读诊断且拒绝原地升级、generation 不能在同一目录回退、bootstrap marker 每个
静态字段不匹配即拒绝、AppendEntries 配置批次遇到错组/非静态成员时不部分落盘、
snapshot payload v1/未知版本与每个 group/configuration 字段不匹配在 Restore
callback 前失败、durable snapshot store 的错配置/错组在发布前拒绝，以及只在
term 写入后中断的 bootstrap 恢复、已有配置日志的 initializing 修复、complete
marker 与 term/snapshot/log 丢失拒绝、snapshot-only 完全压缩状态接受、污染/
身份错误 marker 拒绝、proposal 关闭与 leadership-lost 的 indeterminate 分类、
已提交 Apply error，以及 Restore callback 失败后 FSM/Node poison。

测试清理所有自有进程，不使用 mock。该覆盖不等同于物理掉电、torn write、
控制器缓存重排、跨物理主机网络分区或动态成员变更。

最终变更在 `d8c15e8` 的 `git archive` 干净副本叠加 `utils/hashicorpraft` 后复核：
目标包与 `utils/raftstore` 普通测试 `2.521s`/`0.747s`，race `4.551s`，整仓
`go test -p=2 ./...`、`go vet ./...`、Pure Go build 与 Linux/Windows/Darwin
目标编译均通过。该状态仍不等于生产 Authority 接线验收。

## 后续接线条件

把本包接入 Authority 至少还需要：

1. 定义 Authority 命令与 snapshot payload 的稳定版本/迁移/回滚；
2. 把现有 namespace、placement、writerlease participant 的 Apply 与精确
   snapshot cut 接成一套确定性 FSM；
3. 对旧 weighted journal 提供显式 source-neutral 迁移，不在原地混写；
4. 用三独立进程验证生产启动、leader kill、follower 追齐、snapshot 安装、
   restart、日志损坏和多域 watermark，再切换默认引擎；
5. 加入 TLS/认证与跨主机网络故障边界，或明确限定可信私网部署。

在以上完成之前，默认生产引擎仍是现有 weighted 实现。
