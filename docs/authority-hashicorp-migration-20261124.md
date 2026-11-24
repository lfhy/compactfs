# Authority 到 HashiCorp Raft v1.8.0 的安全迁移前置

日期：2026-11-24。范围：现行固定成员 weighted Raft Authority 到版本化
`utils/hashicorpraft` 的离线迁移设计、受认证 RPC 桥接、equal-voter 映射与回滚
围栏。本文不表示生产已经切换；当前默认仍是 `utils/raft` weighted 引擎。

## 结论

- 不能把 HashiCorp Raft 的 msgpack RPC、私有 snapshot stream 或 term/log 直接塞进
  现行 `authority.raft` 的 opaque `raft.Request`。生产桥接应在现有集群身份与
  控制 listener 上增加版本化、逐请求认证的 `raft.Transport` 适配；默认 TCP
  transport 只作为独立测试和显式可信私网模式保留。
- HashiCorp 静态 voter 没有 weight 和“可投票但不可参选”角色。首轮只接受
  single-voter，或所有静态 voter 正权重相等且都具备候选资格的新组；拒绝
  `5,1,1`、learner 和 priority-only 成员。
- 迁移必须是停写、隔离旧 voter、稳定应用 cut、`CPFSAUS1` v2 → source-neutral
  `CPFSAIM1` v1、fresh HashiCorp 目录、新 GroupID/Generation/incarnation/更高
  AuthEpoch 的离线新建流程。旧 Raft term/index 只能作为 provenance，不能带入新组。
- 新组收到第一条客户端应用写入前才存在无损回滚窗口；之后重启旧组会形成双权威
  历史。此时只能把新组再次离线导出为另一个新组。
- `StartWeightedRaft` 中稳定 cut、domain watermark 完备性、activation 前后屏障和
  同领导令牌复核可以抽为 engine-neutral helper；weighted 节点、加权 quorum、
  `VotingReady`、私有 WAL/snapshot 和 `authority.raft` 不能。
- 生产兼容要求保持 `Config.Weighted=true`、`StartWeightedRaft`、现有 bootstrap、
  默认配置和 `authority.raft` 不变；`CPFSAUS1` v2/legacy v1 与 raw Entry journal
  必须继续逐字节兼容。新引擎只能显式 opt-in，并使用 fresh group。
- `PlanAuthorityMigration`、`ExecuteAuthorityMigration`、destination 校验和 engine gate
  现在都要求稳定 cut：`Pending=false` 且 `Last==Committed==Applied`。规划时或执行前出现
  committed tail 都会 fail closed，不能把未完成 native apply 当作迁移输入。

2026-11-24 最小前置已实现：Authority 根目录 canonical `authority-engine.json` 与 HashiCorp
`EnsureIdentity` 双向拒绝，并覆盖真实旧 bbolt 回填、snapshot/restore 入口和 Linux 子进程竞争。
它只建立目录所有权，不是 migration manifest，也不提供 FSM、认证 transport、fresh-group
新建或回滚授权。见 [目录门禁](authority-engine-ownership-20261124.md)。

## 1. 认证 RPC 与 plain TCP transport

### 现行 weighted 调用链

`cmd/cluster.RunRuntime` 组装的 peer 调用是：

```text
RuntimeConfig
  -> weightedRPCPeer.Call
  -> cluster.RPCClient.Call("authority.raft", raft.Request)
  -> cmd/server 认证后的 other handler
  -> authority.HandleRPC
  -> handleWeightedRPC
  -> utils/raft.Node.Handle(ctx, principal.ID, request)
```

物理身份来自 `cluster.Principal.ID`，当前 handler 先要求 `meta` role，再把该 ID
交给 weighted core。请求正文是 weighted 自有的 `raft.Request`/`raft.Response`。

`utils/hashicorpraft` 当前则在自己的 `Start` 中直接创建
`raft.NewTCPTransportWithLogger`。HashiCorp `raft.Transport` 承载
AppendEntries、RequestVote、PreVote、TimeoutNow、pipeline 和 InstallSnapshot，
使用 HashiCorp 自己的协议编码和持久 snapshot store。两种协议没有共享 wire
types、index 或 lifecycle，不能同 method 混发。

### 推荐桥接

给 `utils/hashicorpraft.Options` 增加窄的 transport injection，例如已构造的
`raft.Transport` 或工厂；`nil` 继续走现有 plain TCP，默认测试和显式可信私网
行为不变。Authority 组装层提供一个实现 `raft.Transport` 的 authenticated bridge：

```text
HashiCorp raft.Transport
  -> bounded/versioned RPC envelope
  -> cluster.RPCClient.Call over existing authenticated control listener
  -> cmd/server method routers
  -> bridge inbox
  -> raft.NewRaft 的 Transport.Consumer()
```

不用现有 `StreamLayer` 直接包一个普通 WebSocket 请求的关键原因是：
`NetworkTransport` 解码后会合并所有连接，仅暴露 RPCHeader，不能把每条 RPC
可靠绑定到实际 MFA/HMAC 认证的 physical principal。若用 StreamLayer，攻击者可
在认证连接里伪造另一成员的 RPCHeader。逐 RPC 适配可在入队前核对 principal，
再交给 HashiCorp FSM。

建议使用独立 method 和严格 canonical JSON envelope，例如：

```text
authority.raft.hashicorp.v1.call
authority.raft.hashicorp.v1.snapshot.begin
authority.raft.hashicorp.v1.snapshot.chunk
authority.raft.hashicorp.v1.snapshot.finish
authority.raft.hashicorp.v1.snapshot.wait
```

`raft.Transport` 的方法必须有显式映射，不能只实现 `AppendEntries`：

| HashiCorp v1.8.0 方法 | 桥接语义 |
| --- | --- |
| `Consumer()` | 只有通过入站认证、group/成员/长度/配置校验的 RPC 才进入单一 inbox |
| `LocalAddr()` / `EncodePeer` / `DecodePeer` | 使用静态成员 ID 的 canonical 地址编码；未知或非成员地址 fail closed，不把任意 IP 当身份 |
| `AppendEntries` | 每次一个 `authority.raft.hashicorp.v1.call`，响应绑定同一 source/target/group/term |
| `AppendEntriesPipeline` | 首版返回 `raft.ErrPipelineReplicationNotSupported`，由上游同步复制 |
| `RequestVote` / `WithPreVote` | 同样走 `call`，保留 PreVote 的 term 语义；不得把 PreVote 当正式投票 |
| `InstallSnapshot` | 同步的 begin/chunk/finish/wait 序列，见下节 |
| `SetHeartbeatHandler` | 可以注册快速通道，但快速通道仍必须经过同一认证、group 和 term 校验 |
| `TimeoutNow` | 走认证 `call`；只有迁移/显式转移时才允许，不能成为绕过 activation fence 的入口 |
| `WithClose` / `Close` | 关闭 inbox、拒绝新 RPC、取消所有 in-flight chunk/wait，并等待本地 worker 退出 |

HashiCorp 的 `AppendEntriesRequest.Entries` 可以携带 `LogConfiguration`，
`InstallSnapshotRequest` 还携带 `Configuration` 和 `ConfigurationIndex`；follower
在快照 restore 后会直接采用这些配置。桥接层和 `SnapshotStore.Create` 必须把
每个配置项与迁移 manifest 固定的成员 ID/地址/权重等价类摘要比较，拒绝未知、
空配置、动态增删 voter 和本地 `AddVoter`/`RemoveServer` 路径，否则“静态组”
只是调用方约定，不是可执行的边界。

`call` 一次只承载一个 AppendEntries、RequestVote、PreVote 或 TimeoutNow 请求及
响应。首版可以让 `AppendEntriesPipeline` 返回
`raft.ErrPipelineReplicationNotSupported`，由上游走同步复制；这是语义正确的
安全接入点，不是性能完成。随后再以相同 envelope 实现有界并发 pipeline。

每个入站请求至少要拒绝：

- 非 `meta` principal、principal.ID 与 envelope source 不同、source/target
  不是持久静态成员、target 不是本机；
- 未知 format/version/kind、重复或未知 JSON 字段、非 canonical JSON、尾随值；
- 错误 GroupID/Generation、旧/新 engine identity、已关闭的 transport；
- RPCHeader.ProtocolVersion 超出固定 adapter 范围、RPCHeader.ID/Addr 与认证
  source 或静态成员地址不一致；
- 超长 entry/batch、非法 term、非法配置或 snapshot size。

响应也要带 format/version、GroupID/Generation、反向 source/target 和严格长度/
摘要。网络层 HMAC 仍是传输身份边界；envelope checksum 只检测损坏，不是 Byzantine
签名，也不能替代旧 voter fence。

`cluster.RPCClient` 会把请求按 JSON 编码，`[]byte` 会 base64 膨胀约 4/3；
因此不能只按 raw entry/batch 上限判断是否低于 64 MiB。桥接必须对 canonical
JSON body 做编码前/编码后双重限额，保证最坏转义仍不超过 `MaxMessageBytes`；
超限应明确拒绝或让 HashiCorp 缩小 batch，不能截断 entry。首个版本应把
`MaxAppendEntries` 和批量字节预算调低到可证明的上界，并在测试中覆盖单条大
entry、刚好边界和超限。

### Snapshot 桥接

`MaxMessageBytes` 当前最多 64 MiB，而 Authority 镜像上限为 1 GiB、adapter
snapshot hard limit 为 16 GiB，因此不能把 `io.Reader` 一次收集成一个 RPC body。
InstallSnapshot 必须使用有界流：

1. `snapshot.begin` 核对认证 source、target、group/generation、请求 index/term、
   snapshot version、声明 Size 和 chunk ceiling，并分配有 TTL、绑定 source 的
   私有 staging token；
2. `snapshot.chunk` 使用显式 offset、长度和 SHA-256，拒绝 gap、跨已写字节冲突、
   超限和跨 token/source 使用；相同 offset+bytes 的重试幂等；
3. `snapshot.finish` 只封锁 staging、fsync、校验精确总长度与整 payload SHA-256，
   然后把 staging reader 交给 HashiCorp consumer；它不返回“snapshot 已恢复”的
   假证明；
4. `snapshot.wait` 以短控制 RPC 轮询上游 InstallSnapshot response，避免一次 RPC
   跨过集群 `MaxCallDuration`；完成后删除 staging 并按 `(source,index,term,digest)`
   在有界窗口内返回相同结果；
5. 取消、超时、乱序、错误 checksum、跨 token 攻击或重启都清理私有 staging，
   不能发布半份文件。

`raft.Transport.InstallSnapshot` 是同步且没有 `context` 参数的调用；adapter 不能
把它实现成“`finish` 后立即返回成功、稍后再异步等 FSM”。它必须在自身有界总
超时内完成 begin/chunk/finish，并等到 follower 的 InstallSnapshot response；
`Close`、raft shutdown 或连接丢失必须中断所有 in-flight chunk/wait。`snapshot.wait`
只是把等待拆成短控制 RPC，避免一次 `cluster` 调用超过 `MaxCallDuration`，并不
改变上游同步语义。

真正的 Authority snapshot envelope/checksum、FSM Restore poison 和 applied
cut 仍由 adapter/Authority 层校验；transport checksum 只保护字节流。

### 真实测试门槛

不能用 mock RPC 或同进程内存 FSM 代替恢复。桥接至少需要：

- 三个独立 HashiCorp Authority 进程、独立目录和真实 loopback 控制连接；
- 真实验证 AppendEntries、PreVote/Vote、同步 fallback、leader SIGKILL、重启追赶；
- 真实多 chunk InstallSnapshot、响应丢失后幂等重试、错误 principal/header/
  group/token、chunk gap/conflict/超限和跨 source token 负控；
- 全部节点输出和端口清理，且报告仅为同机 loopback，不外推跨物理机或掉电。

## 2. weighted 与 equal-voter 语义

| 现行 weighted 语义 | HashiCorp v1.8.0 静态成员 | 迁移结论 |
| --- | --- | --- |
| 正权重按严格多数计票 | 每 Voter 一票，按多数 | 全部正 voter 等权时可一一映射 |
| `Weight=0` learner | Nonvoter/learner | 当前 adapter 只建 voter，首版拒绝 learner |
| 正权重、`Priority=0` 可投票不可参选 | 所有 Voter 都可参选 | 没有等价语义，拒绝 |
| `5,1,1` 由权重 5 单独构成多数 | 只有 2/3 多数 | 拒绝，不能改配置后重启 |
| 固定配置，无在线 membership | 有动态 API，但 adapter 未接 | 迁移仍只建 fresh static group |
| 丢 WAL voter 经旧组 quorum 认证恢复 | 标准 Raft 假定 stable storage | 保留外层 fencing/空盘恢复门禁，另行验收 |

首版只允许：

- 一个 voter；或
- 所有静态 voter 都是正权重、权重完全相等、`Priority>0`，并且没有 learner；
- 新 group 的成员集合、地址、GroupID、Generation 由迁移 manifest 明确固定；
- 新旧 engine 不互相打开目录，不按文件名或目录内容猜测引擎。

虚拟拆分 `5` 为五个 voter 会改变物理故障域、成员 ID、配置哈希、transport 和
恢复语义，不能称为“未修改 HashiCorp Raft 的 `5,1,1` 等价替换”。

## 3. 停写、导出、身份与回滚

### 迁移前必须证明

1. 停止所有客户端准入、maintenance、导出入口和新迁移操作；排空已准入请求；
2. 旧 weighted group 仍有 quorum，active leader 完成 fresh `ReadBarrier`；
3. Authority 达到 `Last == Committed == Applied`、无 pending，所有注册
   domain 都有 participant，native watermark 精确等于 Authority；
4. 在持迁移屏障时捕获一个 `CPFSAUS1` v2；保留旧 Raft WAL/snapshot、Authority
   bbolt、所有 native DB 和哈希，不能原地改写；
5. 停止并隔离全部旧 voter，保存可审计的 fence/停止证据；新组激活前旧 voter
   必须一直不可达、不可写。

仅调用 Authority `Quiesce` 或关闭 leader 不能证明其他旧 voter 永久停写。生产
部署必须有进程/主机/网络层的 owner fence，不能把“target 已选主”当作 fence。

### Source-neutral image

`CPFSAUS1` v2 适配出
[`CPFSAIM1` v1](authority-snapshot-image-20261124.md)：只保留稳定的 Authority
应用 cut、raw Entry journal、domain watermarks 和 participant native bytes。
source node/incarnation/epoch 仅作为 provenance，不包含 weighted term、Raft
index、role、leader 或 readiness，也不能授权目标写入。

`CPFSAIM1` 只证明字节/长度/canonical framing 和内部应用链；目标仍必须：

- 重建新 Authority bbolt 时把 destination cluster/node/incarnation/epoch 写成
  目标身份，并把 source NodeID/epoch 保留为迁移 provenance；
- 保持原 application sequence 和 hash chain；未来命令从 source `Applied+1` 开始；
- 对每个 native domain 安装同一 digest 的 fresh 数据库，重开并复核 marker；
- 拒绝同 source cut 的不同 digest、未知版本、截断、尾随、非 canonical 或
  journal/domain watermark 不一致。

### 持久 migration manifest

至少要新增独立版本化 manifest（计划，尚未实现）：

```text
format="compactfs-authority-migration", version=1
migration_id, previous_record_sha256
source: cluster/group/generation, engine="weighted-v1",
        applied/head, image_sha256, per-domain digests
target: cluster/group/generation, engine="hashicorp-raft-v1",
        members/config_sha256, incarnation, epoch
phase: prepared | source_fenced | target_installed |
       target_bootstrapped | target_activated | rollback_closed
target: local native/manifest digests, engine identity/bootstrap digests
```

每个持久记录都必须 canonical、带 SHA-256、拒绝未知字段/版本，并把
`migration_id` 确定性绑定 source cut、neutral image digest、target GroupID/
Generation。发布使用同目录 temp、file fsync、`RENAME_NOREPLACE`/hard-link
NOREPLACE、目录 fsync，再重开校验。相同输入重复执行必须幂等；同一 migration ID
不同 bytes、同一 source cut 不同 image digest、或同一 target 目录不同 GroupID/
Generation 必须冲突 fail closed。

manifest 不是 Raft commit。它只记录离线操作 intent 和证据；不能让 source
identity 或 target 的一个成功选主自动解除旧 fence。

### 新组身份与启动

- 全新 GroupID、`Generation+1`、fresh engine directory、一次性 bootstrap；
- `hashicorp-raft-v1` 的 engine identity 已绑定 cluster、node、peer、
  incarnation、epoch、GroupID、Generation 和固定成员/配置摘要；迁移仍需在
  manifest 中独立记录 source image digest，不能把 target identity 当成来源认证；
- `AppendEntries` 中的 configuration log 与 `InstallSnapshot` 的
  `Configuration`/`ConfigurationIndex` 必须逐项匹配迁移 manifest 的固定成员
  摘要；HashiCorp follower 在 snapshot restore 后会直接采用 leader 提供的
  configuration，adapter 不校验就等于允许迁移后通过快照动态换成员；
- bootstrap marker 已绑定同一 GroupID/Generation/member digest 等静态身份，但尚未
  包含 source image digest；在 migration manifest 真正落地前，旧 weighted bootstrap
  DB/file 仍不得读取或复制；
- 每个目标成员先本地安装并重开验证 neutral image，再启动已消费 bootstrap 的
  engine；没有完整本地镜像不能成为 voter；
- 新 leader 必须在开放客户端前完成 quorum/leader barrier、application head、
  全部 domain watermark、native 数据摘要和 Data PersistentGate ACK；
- 在旧 fence 证据落入 migration record 之前，新组不得接受第一条客户端命令。

### 回滚边界

- **Target 尚未接受任何客户端应用写入**：停止 target 并确认其 durable log 只有
  bootstrap/config/no-op、Authority 序列仍等于 migration cut；然后由迁移操作显式
  解除旧 fence，恢复旧目录。不能由 target 自动解除。
- **Target 已接受第一条应用写入**：旧组不能重启，否则会出现两个 authoritative
  histories。只能停止并 fence target，以新组稳定 cut 再次导出 neutral image，
  新建第二个 fresh group；或明确接受数据损失，不能称无损回滚。
- 旧 weighted Raft WAL 不能在 target 中原地打开、升级或“兼容写”；新 engine
  也不能用旧目录的空盘恢复逻辑自动重建投票身份。

## 4. `StartWeightedRaft` 可抽离范围

可先抽为 engine-neutral、且不改变现有行为的 helper：

- stable Authority cut：`Last == Committed == Applied`、无 pending、无
  indeterminate proposal；
- 注册 domain 集合与 participant capture/restore 完备性；
- 稳定锁内复制 status/watermark callback，读取 native watermark 后再核对 cut/
  leadership token 未变化；
- activation 前 fresh quorum/read barrier、watermark 校验、activation callback、
  activation 后再次 barrier，并要求 leader/term 或 engine epoch 未变化才发布
  Activation；
- activation generation 递增、旧 session/core retirement 的边界描述。

仍属 weighted/engine-specific，不能现在抽成“通用能力”：

- `*raft.Node` 的 `Open/Start/Handle/ProposeInTerm/Status/ReadBarrier`；
- `VotingReady`、丢本地 WAL 的非 voter 追赶、加权 ACK 和配置哈希；
- `CPFSRSN1`/snapshot file/anchor/generation、完整 weighted InstallSnapshot；
- legacy command writer、weighted transaction gate 和 `authority.raft`。

安全顺序是先新增纯 helper，用 existing weighted 黑盒测试固定 callback/barrier
顺序和失败原子性，再让 `StartWeightedRaft` 调用它。不要先引入一个大而全的
consensus interface，把 weighted 加权语义藏到未验证的抽象后面。Hashicorp 的
leader term 也不能直接当成 Authority epoch 或 activation generation。

## 5. weighted 兼容约束

本迁移的前置步骤必须同时满足：

- `Config.Weighted=true`、`StartWeightedRaft`、`authority.raft`、weighted
  bootstrap/config/TOML 默认值和现有 CLI 路径不变；
- `weightedTransact` 继续输出原 raw `Entry` JSON；版本化 command envelope 不进入
  weighted Raft WAL 或 snapshot journal；
- `CPFSAUS1` v2 外层 magic/header/section/framing 字节不变；legacy v1 仍可读取；
- 稳定 cut 的 `CPFSAUS1` 与 neutral `CPFSAIM1` 都有 frozen golden、真实 weighted
  capture 和 decode/re-encode 测试；
- 新 engine 的存储、identity、bootstrap 和 snapshot 不能与 weighted 目录互开；
- 旧 binary 遇到新的 engine marker/directory 必须 fail closed，新 binary 遇到
  weighted directory 也必须显式拒绝，不能把它当空盘或默认 weighted；
- 生产 HashiCorp 接线必须单独 opt-in，默认构建/启动仍只跑 weighted 路径。

## 最小可提交步骤

1. **snapshot image 基础步骤**：neutral in-memory image、`CPFSAIM1` v1 codec、
   weighted adapter、frozen goldens 与真实 weighted capture 字节回归。工作树已
   有未提交实现和[格式说明](authority-snapshot-image-20261124.md)，应独立审查
   后提交，不接生产。
2. **显式 consensus/engine identity**：adapter 的 v2 static group identity、
   bootstrap marker、snapshot 与持久配置摘要已独立实现（见
   [HashiCorp engine](hashicorp-raft-engine-20261124.md)）；把 `Weighted bool` 与
   `Status.Consensus` 的隐含模式改为显式 Authority engine ID/version、双向目录拒绝
   和兼容 golden 仍未完成。
3. **authenticated Raft transport bridge**：给 `utils/hashicorpraft` 增加
   transport injection，实现版本化 RPC adapter、逐请求 principal 校验和有界
   snapshot staging；默认 TCP 不变，opt-in 三进程真实测试。
4. **Hashicorp Authority FSM**：复用 neutral command/snapshot image，接
   namespace/placement/writerlease participants，实现判断 Apply、domain marker、
   activation barrier；不切换生产默认。
5. **offline migration manifest/tool**：stable-cut 导出、no-replace 发布、fresh
   target/bootstrap、同 cut 冲突、重复幂等和 target-before-write 回滚演练。
6. **产品 opt-in/切换前置**：生产进程/lifecycle、旧 voter fence、AuthEpoch/Data
   gate、三 Meta/RF3/独立 Auth、leader kill/追赶/snapshot/fatal recovery 矩阵。
   完成后才讨论默认切换；任何一步不能与上一个“大提交”混在一起。

当前不应直接进入第 2 步剩余部分及第 3–6 步的代码接线：即使 static identity 与
snapshot codec 已能编译，Authority engine ID、transport、bootstrap migration 和
rollback manifest 尚未形成可验证闭环，先提交生产半接线会制造可静默误开的双引擎状态。

## 明确未完成

- 未实现 authenticated HashiCorp transport、真实生产 RPC 路由或 engine 注入；
- 未实现 Hashicorp Authority FSM、neutral image 的文件发布、持久 migration
  manifest、source image digest、source fence 或 target activation；static
  group identity v2 与 snapshot/bootstrap 配置摘要已实现，但尚未接入生产；
- 未实现 equal-voter 配置校验、nonvoter 映射、在线 membership、自动 compaction；
- 未执行新旧 engine 混开、`5,1,1`/priority-only 负控、target 回滚、三进程
  HashiCorp Authority、跨物理机或物理掉电矩阵；
- 当前 `CPFSAIM1` 仍要在内存中构造完整 journal/domain/wire payload，不能宣称
  常量内存；native domain 的业务语义仍由 participant 负责。
