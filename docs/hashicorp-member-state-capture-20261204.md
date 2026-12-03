# HashiCorp 成员本地 native/durable 采集（2026-12-04）

本步父提交 `337f70fd84f46f1031ff777442266df9b2670a56`。新增当前 Leader/Follower 均可使用的 **LocalOnly** 证据 API、精确 admin RPC 与 CLI，固定原始 leader application anchor，完整核验每个成员的原生内容和本地恢复链。它不取得 fresh quorum，不产生产品 owner、Complete 或 serving 权限。最终受影响包普通/race、全仓测试、vet、纯 Go 构建全部通过；这只闭合本地成员采集，不能据此宣布生产迁移完成。

## 实现与接口

| 源码 | 行为 |
| --- | --- |
| `fs/cluster/authority/hashicorp_member_capture.go` | `CaptureHashiCorpMemberState`、v1 request/result、静态链及本机 identity、双纯读 observer |
| `hashicorp_member_capture_codec.go`（同包） | 严格 request/result 编解码，拒绝未知/重复/trailing/null JSON，验证摘要和预算 |
| `hashicorp_native_verification.go`、`hashicorp_durable_verification.go`（同包） | 复用完整 journal/native/snapshot/recovery 核验；仅新 member 分支免 leader barrier |
| `product_initialization_capture.go`（同包） | 新 profile 双读原八份 canonical 记录；旧 profile 仍要求第九份本地 Complete |
| `admin_member_state_capture.go`（同包） | `AdminHashiCorpMemberStateCaptureHandler`，仅 `authority.migration.capture_member`、admin、精确 service |
| `cmd/server/meta_member_capture.go`、`meta_raft.go`、`meta_migration.go` | Meta 原认证/缓存撤销与 Run life、精确管理旁路；不借用 leader Files owner |
| `cmd/auth/member_capture.go`、`raft.go` | Auth 原 native current snapshot 精确管理员/版本/generation 观察；拒绝 physical 身份 |
| `cmd/server/migration_member_capture.go`、`migration_fence.go` | 本地有界输入、原 leader 文件 SHA/cut/static binding、选定成员 RPC、证据 file/parent Sync |

新公开类型为 `HashiCorpMemberStateCaptureRequest`、`HashiCorpMemberStateCapture`、`HashiCorpMemberStateCaptureBinding`、`HashiCorpMemberStateWindow`、`HashiCorpMemberStateObserver` 与 `MemberStateAdminObserver`；新增四个 `Marshal/DecodeHashiCorpMemberStateCapture[Request]` 函数。旧 leader native/durable、`capture-init` 和 `capture-init-effects` 的 barrier/owner 条件保持原样。卷、WAL、快照格式、默认引擎、Sync、RF3、Lease/Fencing 和 FUSE/Afero/NBD 确认边界均未改变。

请求固定 source CPFSAIM1 原字节及 SHA、原 v2 rollout/target/receipt/hold 摘要、ExpectedNodeID、完整 ExpectedApplication、LeaderNodeID/Term 和原 leader capture **文件完整字节 SHA**。core 验证这些输入的一致性，不替操作者认证外部 leader 文件的来源或新鲜度。CLI 额外严格解码原 v1 ProductInitializationCapture 文件并逐项比对，不能以新 capture 或 effects wrapper 刷新锚。

复用现有 lifetime gate 和 Apply guard 只为本地所有权。要求真实 Started Leader/Follower、固定 term/leader、完整应用前缀、无 fence/pending/poison/suspend/replay、`Last=Commit=Applied` 且最终角色/term/frontier 不变。Follower endpoint term 从真实 owned retained log 或同 index snapshot 取得，不能用 CurrentTerm 冒充。每个原生域按 source+精确 committed tail 完整重建，所有已发布 snapshot 全量核验，selected base 还须连续恢复 suffix。FSM Kind/Payload 和本地 Raft index 不强行跨成员相等；shared application cut 相同且每份身份分别绑定自己的 target member。

原始 source、journal、store、snapshot 和八份 canonical records 共用 Records/Bytes 预算（上限65,536/64MiB），native scratch 仍遵守各回调原限额。source32MiB，request/result48MiB，RPC64MiB。独立 owned 输入/输出和双 observer map；observer 只读 native 身份/life，不得重入 Authority/Gate/Quiesce、取 mutation 锁或访问网络。所有错误返回零证据。取消不能中断既有 mutex/bbolt/Sync 或忽略 ctx 的回调。

## 首次失败与修复范围

所有原始文件、完整 Go/module 输入、执行日志与测试 ELF 在本机隔离根保留：

`/srv/compactfs-xfs/disk2/cpfs-follower-proof-root-20261204-xcywq5st`

| 版本 | 实际结果与修复 |
| --- | --- |
| `source/` / `SOURCE-v1.json`、`precompile-v1/` | 真实编译 FAIL：新增 core 文件未使用 encoding/json；未执行测试。仅去掉该 import 后预编译v2成功，不算行为测试 |
| `attempt-v2/`、`main-qa/` | affected exit1：独立真实 frontier drift 被误报 ErrRaftFSMReplay；真实 Meta follower 无完整 frontier。Auth 包局部通过，不提升整体资格 |
| `attempt-v3/`、`focus-v3/` | ObserveDurableState 后在解释日志前检查实际 frontier：独立测试与 Auth 通过；Meta 仍失败 Last1513/Commit1512/Applied1512 |
| `attempt-v4/`、`focus-v4/` | member 取得 Apply guard 后先拒绝已知不完整 frontier，避免无效原生重建；Meta 仍失败 Last1519/Commit1518/Applied1518 |
| `attempt-v5/`、`focus-v5/` | 显式暂停本夹具自有 Data 心跳后，原完整条件下三包定向测试 exit0（10.829617s whole command）；不是繁忙集群可用性资格 |
| `attempt-v6/`、`main-qa-v6/` | 最终版本强化 defer 恢复及 T/t 观察；完整五门禁全部 exit0，命令/耗时/输入/日志/ELF见[机器记录](hashicorp-member-state-capture-20261204.json) |

根因证据：原 Meta 夹具三台 Data 各40ms心跳；`node_failover.go` 的成功注册/续约，经 `meta_raft.go` 的 LeaderBarrier，最终 `engine.Barrier` 追加 Raft LogBarrier。约75条/s，与20秒从约41推进到1513/1519吻合，而 application 仍为10。`Commit==Applied`，不能归因于 FSM 没完成。这里证明持续 barrier 流与失败切面，未逐条归因全部日志，也没有优化或改变心跳/确认路径。

保留原40ms和完整 frontier 条件。新正面 Meta 测试只在成员采集段短暂 SIGSTOP 本次创建的三个 Data child；三台 Meta/真实 mTLS Raft始终运行。首次 STOP 前注册恢复清理，按 exact Process/PID 恢复全部成功暂停者，实际 /proc T/t 确认暂停/恢复；外层 defer 先于 child stop/join。采集后立即 SIGCONT，窗口须小于1分钟；原 source writerlease TTL 为3分钟，与默认30秒的 Data 注册 lease 不同，暂停不提供 Data lease 有效性的保证，再执行全部原 RF3 backend 写读、旧 writer 拒绝、切主、多数派丢失、冷恢复及正常 join/端口断言。暂停期间不宣称 Data serving-ready，不作为 TTL/fencing 替代。这是明确的静止 heartbeat 窗口资格，繁忙时采集可用性与正式 operator drain 仍 **OPEN**。

## 测试与环境

独立测试使用真实三节点 mTLS/Raft，覆盖所有成员、旧接口拒绝 follower、same-marker RAM/持久内容损坏、CRC合法但内容错的 snapshot、真实 pending Apply/取消/追平、真实新 barrier 漂移、Close join、malformed committed poison、严格 codec/预算和 owned map。它的静态链/owner 是显式机制夹具，不是实际产品迁移资格。

真实 Meta/Auth 用原非空 weighted native 源和三进程产品 supervisor，固定原始 leader capture，再取三份成员证据；至少一个当前 follower Activation=0/Active=false/无 local Complete，采集前后不产生 grant/Complete、不推进应用 cut。Meta 另通过真实 CLI 在该 follower 取一份。后续 release proof 仍是明示 opaque operator fixture，全部原业务/故障/冷恢复断言保留。

主执行环境为单宿主 Linux/amd64、Go1.26.0，go.mod最低1.25.0；普通/full/vet/build CGO0/GOWORKoff，race CGO1/GOWORKoff。仅 disk2 隔离目录及短 TMPDIR `/srv/compactfs-xfs/disk2/sp.ggqk5zpa`。未写 /data1、未停止用户服务、未修改 engine2、未跑性能矩阵或 push。最终输入为1,677个 Go/module文件（父1,668；新增9、修改11、父未变1,657；功能20Go=13生产+7测试）。构建 ELF 为父337f70fd+dirty功能源，不是 clean新HEAD性能资格。

最终五门禁在同一份1,677输入上执行，前后 SHA 不变：

| 命令（均GOWORK=off） | CGO | wall seconds | exit |
| --- | --- | --- | --- |
| go test -count=1（authority、cmd/auth、cmd/server、cmd/cluster、cluster/auth；实际Meta/Auth opt-in） | 0 | 96.681462 | 0 |
| 同五包 go test -race -count=1（实际Meta/Auth opt-in） | 1 | 194.208030 | 0 |
| go test ./... | 0 | 116.960660 | 0 |
| go vet ./... | 0 | 1.664333 | 0 |
| go build -trimpath -o bin/compactfs . | 0 | 4.068939 | 0 |

[机器记录](hashicorp-member-state-capture-20261204.json) 保留最终及历史命令/退出码/耗时、完整输入清单、测试ELF和日志/产品ELF引用与 SHA。普通/race两种模式各真实Meta/Auth，共26次产品child launch，原断言和独立审计均确认退出/日志无race；独立重绑按变体去重共30个声明端口，未发现所属进程残留。14份最终成员证据逐项匹配原leader raw SHA/cut/local identity、完整frontier与外层digest；原release计划/12份grant精确字节也通过复核。Meta暂停窗口普通约0.145秒、race约0.626秒，仅覆盖明确静止心跳采集；恢复后的原RF3/故障/冷恢复检查通过，不授繁忙采集可用性资格。

## 运维入口与未完成项

先由可信操作者取得原始 leader `capture-init` v1文件与 source image，并验证来源/预期 cut。创建新外层 request 元数据，Base.SourceImage 留空，填完整旧 Base expected hashes、local member ID、原完整 leader application 和 raw-file SHA。保持固定输入，逐成员显式调用：

```bash
cpfs server migration-fence capture-member --config= \
  --cluster-config admin.json --service meta --server http://MEMBER:PORT \
  --request-file member-request.json --image-file source-image.bin \
  --leader-evidence-file original-leader-capture.json \
  --evidence-file member-evidence.json
```

同一 `migration_fence` TOML 下新增 `capture_leader_evidence_file`，其他 capture 输入/输出键复用原注册。证据0600/no-replace/file+parent Sync；stdout失败不回滚已持久文件。目标成员不完整或发生 role/term/frontier 变化就返回无证据错误，不能放宽条件或重采新 leader 锚掩盖漂移。

**仍未完成**：原 coordinator activation 后 raw raft.db inventory 漂移；全员语义 proof-set/控制历史与 verified serving consumer；v6 release_pending 集成、真正 operator drain/fence、完整迁移和 fenced rollback；繁忙集群 local capture 可用性；正式 old/new对比及吞吐差距；在线RAID/EC故障重建写入与剩余门禁/group commit；跨物理机和物理掉电。三份本地观察不自动成为 whole-target transition proof。历史百万文件报告与原RF3/RAID功能证据不因本步被重算或提升。
