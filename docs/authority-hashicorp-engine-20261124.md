# Authority 运行在真实 HashiCorp Raft 集群（2026-11-24）

本步把既有的 Authority 应用日志真正接到 `utils/hashicorpraft` 上：新增
`hashicorp-raft/v1` engine 标识、可在 marker 门禁下打开的 Authority 目录、
mutual-TLS 静态成员运行时，以及三独立 OS 进程的选主、提交、`SIGKILL`、
重启重放和负控证据。生产 `cmd/server/meta` 与 Auth 的默认 engine **仍是
`weighted-raft`**。本步还把显式 `consensus.engine=hashicorp-raft` 的 cluster JSON
组装接入 Meta/Auth：启动前加载 CA、证书、私钥和静态成员证书 pin，构造
`SecureTransport`，并选择 HashiCorp Authority 路径；默认仍是 weighted。离线
`ExecuteAuthorityMigration`/`RollbackAuthorityMigration` 已提供独立 destination staging
和 quarantine 证据；Meta/Auth 还支持显式 TOML/CLI override，但 native domain copy 和生产 rollout 仍未完成。

cluster JSON 中的共识段形状如下（证书文件路径可使用 `~`，相对路径按进程当前工作目录
解析；证书 pin 是叶证书 DER 的小写 SHA-256 十六进制）：

```json
{
  "consensus": {
    "version": 1,
    "group_id": "meta-authority",
    "generation": 1,
    "engine": "hashicorp-raft",
    "members": [{"id": "meta-a", "endpoint": "https://meta-a:7410", "weight": 1, "priority": 1}],
    "hashicorp": {
      "group_id": "meta-authority",
      "generation": 1,
      "bind": "0.0.0.0:17410",
      "advertise": "meta-a:17410",
      "members": [{"id": "meta-a", "address": "meta-a:17410"}],
      "ca_file": "/etc/compactfs/raft/ca.pem",
      "certificate_file": "/etc/compactfs/raft/meta-a.pem",
      "private_key_file": "/etc/compactfs/raft/meta-a.key",
      "server_name": "compactfs-raft",
      "peer_certificates": {"meta-a": "<leaf-sha256>"}
    }
  }
}
```

`members` 的两份列表必须逐一对应，所有成员都要有 pin，且本节点的 `id` 与
`advertise` 必须在静态成员中。配置校验和 TLS 文件读取发生在 Authority marker 发布前；
缺文件、证书解析失败、CA 为空或 pin 不匹配都会 fail closed。

## 运行时结构

```text
Meta/Auth caller
      |
      v
Authority.Transact / ViewBarrier / Check
      |
      +-- gate + term + VerifyLeader
      |
      v
Node.ProposeInTerm (exact caller term)
      |
      v
utils/hashicorpraft callbackFSM
      |
      v
Authority.RaftFSMHooks
      |
      +-- DecodeCommand -> storeCommittedEntry -> applyEntry
      |        (journal/decision first, native Apply and Applied watermark second)
      |
      +-- applied-prefix + authority-raft-fsm-v1 watermark, one bbolt tx
```

没有第二套 Authority 状态机。`StartHashiCorpRaft` 在 `RaftFSMHooks()` 返回的
既有 Apply/Capture/Restore 上启动一个单次使用的 upstream node；状态机仍然是
`authority.db` 的 `entriesBucket`、`stateBucket` 与已注册 native domains。

## Engine marker 与打开门禁

- `EngineID` 新增 `hashicorp-raft`，版本固定为 `EngineVersionV1`。
- `Config.Hashicorp` 与 `Engine` 必须成对出现：
  - `EngineHashiCorpRaft` 必须有完整 `HashicorpConfig`，包括 group/generation、
    bind/advertise、静态成员、mutual-TLS transport 和计时器；
  - `weighted-raft`/`paired-authority` 明确拒绝非 nil 的 HashiCorp 配置；
  - 空 engine 的旧 Go 调用仍按原 `Weighted` 布尔映射到 weighted/paired。
- `authority-engine.json` 仍然只由 `ensureConsensusEngineOwnership` 在目录锁、
  marker 格式/身份校验和旧 bbolt 状态检查后发布。Hashicorp 目录创建前也会
  拒绝 weighted 的 `raft/` 状态；反向路径拒绝 `hashicorp/` 子目录。
- marker 一旦是 `hashicorp-raft/v1`，缺少运行时配置的 `Open` 返回
  `ErrEngineIdentity`，不会回退到 weighted/paired；因此 marker 不会声明本 build
  无法通过 Authority 打开路径的 engine。
- HashiCorp 的 upstream store 隔离在
  `<authority-directory>/hashicorp/`（`raft.db`、`snapshots/`、identity 与
  bootstrap marker）；Authority 自己的 `authority.db` 仍位于根目录。
- `weighted-raft`/`paired-authority` 的 bbolt 布局、命令字节、响应形状和默认
  启动路径未改变。它们只在目录里出现 HashiCorp 状态时新增 fail-closed 拒绝。

## 写与读的线性化边界

`Authority.Transact` 在 Hashicorp engine 上的顺序：

1. 取得 Authority gate，读取当前 `Status`；非 `Leader`、term 为 0 或 poisoning
   直接失败。
2. 记录当前 term，调用一次 `VerifyLeader` quorum heartbeat；Authority gate 串行化此前
   proposal，且激活时已确认完整 applied prefix，因此写路径不再追加本地 `ReadBarrier`；随后重新读取 state/
   term，若 leadership 或 term 改变则返回 `ErrNotLeader`。
3. 要求 `Active` 且 `Term` 与本次观察一致；`Pending`、`Applied != Committed` 或
   `Last != Applied` 返回 `ErrNotReady`。
4. 在 `prepare` 产生 payload 后用 `Last+1`、当前 epoch/incarnation、previous head
   hash 组成 canonical `Entry`，编码为既有命令 envelope。
5. `Node.ProposeInTerm(term, data)` 在实际 append 前比较 caller term，并在 apply
   future 返回后核对真实 committed term/index；错误分类：
   - 非 leader/term 改变/入队超时 → `ErrNotLeader`；
   - committed FSM 错误、leadership lost、取消/超时/关闭 → `ErrIndeterminate`；
   - 上游 `ErrCommitted` 还意味着命令已经提交，不能回滚。
6. 成功后再次确认本地 applied prefix 能看到同一 sequence/hash，才返回 `Result`。

`ViewBarrier`/`Check` 仍使用 `VerifyLeader` + `ReadBarrier`，并在 apply 锁下
重新读取 active/term 后调用回调。follower 的 `Transact`/`Check` 不会因为本地
native DB 可读而成功；写与读的门禁都以 term/leader 观察为准，不使用墙钟 TTL。

## Lease、Epoch 与 Fencing 语义

Authority 本身不另造 range lease。上层 writer lease 仍是已有
`fs/cluster/writerlease` domain：其 Acquire/Renew/Revoke 通过同一
`Authority.Transact` 写入 Hashicorp 日志；旧 epoch 的元数据提案只能在
Authority 的同一个 leader/term/apply 边界提交。HashiCorp Raft 负责 term 和
leader 切换；节点失主后：

- `activeTerm` 不再被当前 term 匹配，`Status.Active=false`；
- 后续 `Transact` 的 `ProposeInTerm` 在 append 前被拒绝；
- 已入队但结果不确定的请求永远标成 uncertain，不会返回成功；
- 收到更高 term 的 follower 不会执行客户端写。

这不是额外的分布式锁服务，也不改变 writer lease 的持久 payload/fence 协议。

## Apply 失败、Poison 与快照安装

- FSM Apply 错误（包括命令解码、hash/epoch 校验、native domain Apply 失败）会
  把本进程 runtime 标记为 poisoned；已经提交的日志不回滚。
- poisoned runtime 的 `Transact`、`Check`、`HashiCorpStatus` 等返回
  `ErrNotReady` 或带 poison 原因的错误；activation loop 不再开放写。
- Restore 先完整校验 image/provenance/journal/domain，再调用 participant
  Restore，最后单事务替换 Authority journal、cut 和 FSM watermark。participant
  失败时 Authority 数据库保持不变，但 native participant 可能已经部分变化，因此
  adapter/Authority 都 poison，要求外部停机重开并按持久状态恢复。
- 运行中 InstallSnapshot 不接受回退到更旧 raft index，也不接受 `image.Last`
  小于本机已经应用的 Authority cut；同 application index 必须具有同一 head hash。
- `CreateHashiCorpSnapshot` 只在 active leader 上调用，并先做一次 leader 验证；
  快照 payload 是 engine-neutral `CPFSAIM1`，raft index/term 由 adapter envelope
  绑定，不复制第二套状态机。

## 启动重放：durable watermark 高于最新 snapshot

HashiCorp Raft 重启时会先恢复它自己 durable snapshot，再从该 snapshot 后的
committed log tail 重放。Authority 的 `authority.db` 可能已经应用到比 snapshot
更新的 tail，所以启动时出现：

```text
meta.AppliedIndex < authority raft watermark index
```

是合法窗口，但只允许在 `Start` 尚未完成、且满足下面全部条件的进程内启动重放：

1. snapshot image 的 cluster/source epoch 与当前 config 一致；
2. image 的完整 content-addressed journal 是本机 durable journal 的精确前缀；
3. `image.Last <=` 本机 durable `Status.Last`，不能把 application cut 向前伪造；
4. 只有 snapshot 之后、已 committed 的 Raft tail 才可再次推进 Authority cut。

运行中的 `InstallSnapshot` 没有这个例外；旧的 raft snapshot 或后退的
application cut 一律 `ErrRaftFSMRestoreOrder`。本规则由
`TestRaftFSMStartupReplayAcceptsOnlyVerifiedOlderPrefix` 覆盖 exact-prefix、
divergent-prefix、ahead-of-durable-journal 和 tail replay 四个分支。

## Mutual TLS 与静态成员

`HashicorpConfig` 必填 `SecureTransport`；测试和部署都显式提供：

- CA 根池、节点 leaf 证书/私钥、`ServerName`；
- 所有静态成员的 ID/地址与叶证书 DER SHA-256 pin；
- 固定 `ClusterID`、`PeerNodeID`、`Incarnation`、`Epoch`、`GroupID`、
  `Generation` 和成员集。

`utils/hashicorpraft` 在 TLS 握手后执行 canonical `CPFS-RFT1` hello，逐项比较
cluster/group/generation/epoch、静态成员和证书 pin；认证失败只丢弃连接，不会
停止 accept 循环。Authority 的 `HashicorpConfig.validate` 还会拒绝重复成员、
非本地 advertise、负计时器以及没有 transport 的配置。证书签发、轮换和吊销仍是
部署层职责，未纳入本步。

## 真实进程证据

测试文件：`fs/cluster/authority/hashicorp_cluster_linux_test.go`（Linux build）。

- 每个节点是独立 test binary 子进程：独立临时目录、独立 listener 地址、独立
  `authority.db`/`hashicorp/`，子进程之间只通过真实 loopback TCP + mutual TLS。
- 子进程通过 stdin/stdout 的严格一行 JSON 请求协议执行
  `Transact`、`CreateHashiCorpSnapshot`、status，不使用 mock transport。
- 父进程用 `SIGKILL` 杀进程组，等待 `cmd.Wait` 后从同一目录、同一身份重开；
  重启前删除测试 domain 的本地 convenience state，强制从 snapshot image 和
  durable log tail 重建。
- 覆盖 namespace create、inode attributes、writer-lease acquire 的 3 条命令；
  snapshot 后的 tail；leader `SIGKILL`；剩余两节点选新 leader 并提交；原 leader
  重启追赶；再一次 snapshot + tail + leader `SIGKILL` + 重启；重复重启证明幂等。
- 所有存活节点最终要求相同 `Applied`/`Committed`/`Last`/head hash，并断言各 domain
  applied marker 与 value；每个重启节点至少执行一次 participant Restore。
- follower 写返回 typed `ErrNotLeader`；stale expected term 的
  `ProposeInTerm` 被拒绝且 head/last 不变；raw `Propose` 负控可提交，证明阻止
  stale caller 的是 term gate 而非上游 append；malformed committed command 会让
  全部 FSM poison，随后写失败关闭。

已执行命令与结果（最终提交会在本文件下方补充完整整仓门禁结果）：

```sh
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/authority \
  -run '^TestAuthorityHashiCorpThreeProcessFailoverSnapshot$' \
  -count=3 -timeout=8m
# ok  github.com/lfhy/compactfs/fs/cluster/authority  4.188s

CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/authority \
  -run 'TestAuthorityHashiCorp|TestHashiCorp|TestRaftFSM' \
  -count=1 -timeout=10m
# ok  github.com/lfhy/compactfs/fs/cluster/authority  2.724s
```

测试环境：Linux 6.12.0-211.73.1.el10_2.x86_64，96 logical CPUs，Go
`go1.26.0 linux/amd64`，同宿主 loopback；不是跨物理机网络，不包含物理掉电/
torn-write 证明。

## 生产切换尚未完成的部分

本步已交付 runtime/open 路径、cluster JSON 生产组装、显式 TOML/CLI engine override
和独立 Authority migration staging；`cmd/server/meta` 与 Auth 默认仍使用 weighted，
生产默认没有改变。override 只在加载角色 JSON 后、监听和 Authority.Open 前构造并完整
校验 HashiCorp 配置，不改变 marker、migration cut 或 native domain。切换前
必须完成并 review：

1. 为现有 `[meta.consensus]`/`[auth.consensus]` 或 `--consensus-*` 参数提供部署模板，
   并在真实节点上审核静态成员、group/generation、TLS 文件和证书 pin；当前 override
   不提供动态成员、超时/snapshot 运维策略或部署编排。
2. 生成并审核 `authority-migration.json`，调用独立 destination executor，确认源 cut、
   destination engine、database applied stamp、迁移 id/digest；native participant
   copy/restore 仍由停机部署步骤显式完成，不能把 marker 改名当成迁移。
3. 在隔离的三个 Meta/Auth 进程上启用 Hashicorp engine，验证启动、activation
   callback、snapshot、client Meta RPC、关闭/重启、指标与日志；保持旧 weighted
   目录和旧二进制可回滚。
4. 先做单节点 canary、再逐节点 rollout；任一步出现 quorum 不完整、watermark
   不一致、snapshot restore 失败或 poison，都停止 rollout，回到旧目录和旧 marker。
5. 监控 term、leader、commit/apply 差、watermark、snapshot 成功、TLS 握手失败、
   poison 和 pending writer lease；这些指标不能只由测试文件读取。

回滚不是把新 Hashicorp store 原地改回 weighted：必须停止所有 writer，确认旧
weighted journal/native DB 的完整前缀和 epoch 仍可用于恢复，并按 manifest 重新
规划；任何 cut 分叉都 fail closed，不能删除两套存档。

## 明确限制

- 生产 Meta/Auth 默认没有切换；CLI/TOML override 仅作用于启动组装，没有部署模板。executor 只复制
  Authority bbolt 到独立 destination，不自动复制 native domain、不转换 weighted
  `raft/`，也不自动切换服务配置。
- 本机证据是 loopback 多进程；没有跨物理机、任意网络分区、物理掉电或 torn write。
- `SIGKILL` 验证的是独立进程真实退出，不代表内核/磁盘掉电后的页缓存行为。
- 测试 domain 的本地 convenience state 是测试协议；真实 Meta/Auth 必须由
  registered participants 自己持久化并恢复 deterministic native state，不能依赖
  测试文件。
- HashiCorp 运行时的 `InstallSnapshot` 真实大流量安装只由 FSM/进程重启路径间接
  覆盖，尚无单独的跨节点大镜像网络矩阵。
- dynamic membership、证书轮换/吊销、自动 log compaction 运维策略与跨集群迁移
  仍不在本步。
