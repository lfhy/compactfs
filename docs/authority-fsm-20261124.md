# Authority × HashiCorp Raft FSM 适配（2026-11-24）

本步在 `fs/cluster/authority` 增加 `Authority.RaftFSMHooks()`，把既有的确定性应用日志接到
`utils/hashicorpraft` 的 `Hooks`（Apply/Capture/Restore）。它没有启动任何生产共识，也没有
替换 weighted Raft；生产 Meta/Auth 仍走原 weighted 路径。

## 接线边界

- 适配层 `utils/hashicorpraft` 已有 `callbackFSM`：Apply 只把 `raft.Log` 交给注入的 Hooks，
  Snapshot 在 envelope 中记录 raft 的 `AppliedIndex`/`AppliedTerm`，Restore 先校验 envelope
  身份/摘要/回归，再调用 Hooks.Restore，回调错误即 poison。
- 本步新增的只是 Authority 侧 Hooks 实现，不复制第二套状态机：Apply 使用
  `storeCommittedEntry` → `applyEntry` 的两次持久阶段，域内 native apply 仍由
  `fs/replica`/`fs/meta` 注册的 `ApplyFunc` 完成。
- `RaftFSMHooks()` 在一个尚未启动任何共识运行时的 Authority 上返回三个回调；
  已 Start weighted Raft 或已 Close 的实例拒绝。

## 确定性 Apply

1. `raft.Log.Type == LogCommand` 才解码命令；解码器就是既有 canonical
   `CommandEnvelope`/legacy Entry 混读 codec，payload 上限沿用 `Config.MaxEntryBytes`。
2. 身份校验与 `applyWeighted` 完全一致：decision 只允许空或 `abort`、epoch/incarnation
   匹配、`entryHash` 必须重算相等、payload 不超限。
3. 应用 seq/Previous 链由 `storeCommittedEntry` 的既有不变量校验；命令序列缺口即
   `ErrSequence`，raft index 的跳号（engine 自身 noop/config 条目）不当作应用缺口。
4. `LogConfiguration` 只推进引擎水位，不改应用状态：静态成员在 adapter 存储层已校验，
   FSM 收到配置条目时没有可执行的成员变更。
5. 其它 log type（如 `LogNoop`）返回 `ErrRaftFSMLogType`，不静默跳过。

## 持久水位

- `authority.db` 新增加法 bucket `authority-raft-fsm-v1`，键 `watermark`，canonical JSON：
  `{format, version, index, term, kind, payload_sha256, sequence, head_hash}`。
- 水位与 applied-prefix 的 `saveState` 在同一 bbolt 事务写入（`saveStateTx` 钩子）；
  只有日志真正应用到域之后才推进。
- 同一 index 重放：
  - index == 水位且 term/kind/payload 完全一致 → 幂等返回 `Duplicate=true`，不改状态；
  - index == 水位但内容不同 → `ErrRaftFSMReplay`；
  - index < 水位：命令必须能在 journal 中用 `Sequence` 找到同 `Hash` 的条目才按重复处理，
    否则同样 `ErrRaftFSMReplay`；config 条目因不改变应用状态按重复处理；其它类型拒绝。
- 水位损坏（格式、未知字段、尾随数据、index/term 为 0、bucket 缺失）一律
  `ErrRaftFSMWatermark`，不猜测修复。

## Snapshot / Restore

- Capture 与 Apply 共用 `raftApplyMu`，要求完整 applied 前缀（`Last == Committed == Applied`、
  非 `Pending`），复用 `captureAppliedImage` 生成 engine-neutral `AuthoritySnapshotImage`，
  输出独立 `CPFSAIM1` v1 字节；不包含 raft index/term，index/term 由 adapter envelope 绑定。
- 每个已注册 domain 必须注册 snapshot participant；缺一个就拒绝发布。
- Restore 顺序：解码/neutral 校验 → cluster/epoch 身份 → envelope index/term → 水位顺序
  → participant 校验 → 先恢复各 native domain → 再以**单个 bbolt 事务**替换 journal、
  status cut 与水位。任一 domain 失败时 Authority 数据库不变；adapter 会把 FSM poison，
  要求外层停机按持久状态恢复。
- 回归拒绝：`meta.AppliedIndex < 水位 index` → `ErrRaftFSMRestoreOrder`；等于水位但 term
  或本地 cut 不一致同样拒绝；不会用旧快照静默截断更新的本地状态。
- 恢复后 `Ready/Active=false`，需要原有的激活门禁；同 cut 的 capture 必须与源字节一致。

## 验证

```
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -run '^TestRaftFSM' -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority -run '^TestRaftFSM' -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority -count=1
CGO_ENABLED=0 GOWORK=off go test -p=2 ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
```

覆盖：两台独立 Authority 喂同一命令序列得到逐字节相同的 `CPFSAIM1`；重复 index 幂等、
同 index 换 payload 拒绝；config 条目只推进水位、允许 raft index 跳号；真实 bbolt 关闭重开
后重放旧 index 幂等并继续接受下一条；snapshot→restore 字节一致且恢复后能接受 tail；
旧 index restore 拒绝且不改 cut/native；domain restore 失败不改 Authority 数据库、重试成功；
水位损坏 fail closed；8 goroutine 并发重复 Apply 在 race 下保持 exactly-once 效果。

## 未完成

- 尚未把 `RaftFSMHooks` 接入生产 Meta/Auth：engine marker 仍只有 weighted/paired 两种，
  `StartHashiCorpRaft`、participant 组装、认证 transport、迁移 manifest 与切换演练都属于
  后续独立切片。
- 未在真实三节点 HashiCorp 集群上跑 Authority Hooks：现有 `utils/hashicorpraft` 三进程
  harness 用的是测试 KV hooks，不能替代本适配的端到端证据。
- Restore 持有 apply 锁并调用 participant Restore；participant 不得回调 Authority。
- 本步不证明物理掉电、torn write、目录项重排或跨机网络分区。
