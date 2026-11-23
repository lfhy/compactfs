# Raft 引擎成熟性与兼容性审计（2026-11-23）

## 审计基线与结论

- 审计基线：当前 `main` 提交 `74ea2fee2c06982228ddd193d8c0df0a853596bd`。
- 审计方式：只读源码、`go.mod` 与仓库文档；未修改源码，未运行测试、构建、性能或网络实验。
- 行号以该基线为准，路径相对仓库根目录。
- 审计结论：**不能短期把现有 weighted Raft 原地替换为 HashiCorp/etcd Raft，也不能把二者未经改造地作为 `5,1,1` 等加权组的可选引擎。**
- 可行方向：新增显式版本化的成熟引擎模式，仅用于**全新 equal-weight 或 single-voter group**；旧 weighted 组只能通过 source-neutral 离线导出重建新组。该方向当前尚未实现。

兼容性需要分层判断：

| 层 | 是否可保持不变 | 结论 |
|---|---|---|
| CompactFS 卷结构 `CFSFRM01` v2、chunk/codec、普通 native 数据 | 可通过应用层迁移保留 | 卷格式不包含 Raft 引擎选择，见[format.go](../fs/format/format.go#L12) |
| Authority application journal、domain payload 和 native 语义 | 原则可保留，但必须进入新组 | 不能直接沿用旧 Raft term/index |
| `weighted-raft.db`、`CPFSRSN1`、`CPFSAUS1` 的共识身份 | 否 | 私有格式和加权语义不能由未修改上游引擎直接打开 |

## 源码事实

1. 当前实现是仓库自维护的固定成员 weighted Raft，不是已接入并验证的 HashiCorp/etcd 引擎。[验收矩阵](multiwriter-acceptance-matrix.md#L38)和[未完成清单](../.agents/note/ISSUES.md#L11)已明确这一状态。
2. `go.mod` 没有 HashiCorp Raft 或 etcd Raft 依赖；当前只直接使用 bbolt 作为持久 KV。[go.mod](../go.mod#L5)
3. `Authority` 直接持有具体 `*raft.Node`，没有共识引擎抽象。[weighted_authority.go](../fs/cluster/authority/weighted_authority.go#L20)
4. 现有成员配置在 group 生命周期内不可变，且不支持在线改变成员、权重或优先级。[consensus.go](../fs/cluster/consensus.go#L9)、[weighted-raft.md](weighted-raft.md#L13)
5. 自动 Raft WAL 压缩未实现；只支持默认关闭、需要 verified applied snapshot 的显式前缀回收。[weighted-raft.md](weighted-raft.md#L78)、[compaction.go](../fs/cluster/authority/compaction.go#L38)
6. 运行时 InstallSnapshot 不能在活动进程内替换 native store，只能请求受控重启。[local_snapshot.go](../fs/cluster/authority/local_snapshot.go#L493)

## 2026-11-23 上游版本、许可与持久化接口补充核查

下表为当日对官方 GitHub releases/API、tag、许可和固定版本 `go.mod` 的一次观察，不是未来维护承诺，也不表示已将任何依赖接入 CompactFS。GitHub API 的 `pushed_at` 只证明仓库有活动，不证明安全审计、长期维护或适配质量。原始源码审计本身没有联网；此节是后续独立补充。

| 候选 | 当日官方最新正式 release | 官方许可 / 语言版本 | 核查到的持久化职责 |
| --- | --- | --- | --- |
| [HashiCorp Raft](https://github.com/hashicorp/raft/releases/tag/v1.8.0) | `v1.8.0`，2026-09-16；tag commit `0f543c056e7e577a54b819a62116335c9661a13a`；仓库未归档，API `pushed_at=2026-11-23T15:23:09Z` | [MPL-2.0](https://raw.githubusercontent.com/hashicorp/raft/v1.8.0/LICENSE)；[go.mod](https://raw.githubusercontent.com/hashicorp/raft/v1.8.0/go.mod) 为 Go 1.25.0 | [上游 README](https://github.com/hashicorp/raft/tree/v1.8.0)定义 LogStore、StableStore 和 snapshot/FSM 边界；需要显式选取并验证实际持久存储与传输实现 |
| [etcd Raft](https://github.com/etcd-io/raft/releases/tag/v3.7.0) | `v3.7.0`，2026-06-23；annotated tag 解析后 commit `b867cf13f6bc0dae21204302df97bc2355c3af55`；仓库未归档，API `pushed_at=2026-11-19T14:33:00Z` | [Apache-2.0](https://raw.githubusercontent.com/etcd-io/raft/v3.7.0/LICENSE)；[go.mod](https://raw.githubusercontent.com/etcd-io/raft/v3.7.0/go.mod) 要求 Go 1.26，并声明 toolchain 1.26.4 | [上游 README](https://github.com/etcd-io/raft/tree/v3.7.0)说明库本身只负责 Raft 算法，网络、持久 WAL/hard state、snapshot 与 Ready 顺序由使用者实现 |

CompactFS 当前 `go.mod` 为 Go 1.25.0，因此直接引入 etcd Raft `v3.7.0` 会提高最低 Go 版本；不能静默改变这一兼容边界。[`v3.6.0` 的 go.mod](https://raw.githubusercontent.com/etcd-io/raft/v3.6.0/go.mod)声明 Go 1.23，是可能的兼容候选，不代表其后续安全维护状态已经确认。HashiCorp Raft `v1.8.0` 自身声明 Go 1.25.0，但官方 [raft-boltdb/v2 `v2.4.2`](https://raw.githubusercontent.com/hashicorp/raft-boltdb/v2.4.2/v2/go.mod) 声明 Go 1.26.0；[`v2.3.1`](https://raw.githubusercontent.com/hashicorp/raft-boltdb/v2.3.1/v2/go.mod) 声明 Go 1.20。将 `v1.8.0` 与较旧 store 组合只是待验证候选，Go 最小版本选择、传递依赖、bbolt 兼容、`CGO_ENABLED=0` 实际构建、同步及崩溃语义都未验证，不能凭 go.mod 表面判断宣称可用。

两个上游的许可不同；如果将来分发二进制或第三方源码，应分别核对所选确切版本及其全部传递依赖的许可、notice 和源码提供义务，不能把上游依赖误标成 CompactFS 自有 MIT 源码。这里不是法律意见。

etcd 的官方设计提供批处理、流水线和可控存储/传输边界，HashiCorp 提供较完整的可插拔存储和快照接口；这些是架构特性而非本项目的实测性能结论。尚未在相同机器、拓扑、日志大小、fsync 和工作负载下测量二者，也没有将任一引擎与现行 weighted 实现做 A/B；在真实集成、恢复和故障测试前不能宣称哪个更快。首轮可优先验证 HashiCorp Raft 与 Go 1.25 兼容的 store 组合，并并行评估 etcd `v3.6.0`，但两者都只适用于另建等权/单 voter 组，仍须满足下述引擎 ID、旧格式拒绝、应用日志迁移和 fencing 门禁。

## 现行 weighted Raft 的格式与语义

### 1. Raft WAL 和 hard state

- 每个节点拥有私有 `weighted-raft.db`，bbolt 中保存 `weighted-raft-state-v1`、`weighted-raft-log-v1`、`weighted-raft-snapshot-v1` 和 `weighted-raft-compaction-v1`。[types.go](../utils/raft/types.go#L122)
- Hard state 包含 version、cluster/node ID、成员配置哈希、term、`votedFor`、commit 和校验和；日志条目包含 index、term、kind、data 和 XXH3 校验。[types.go](../utils/raft/types.go#L45)
- `Open` 扫描已持久日志，检查索引连续、term 单调、hard state/配置/快照/压缩 marker 关系和全文件校验；损坏时 fail closed，而不是当作空日志。[types.go](../utils/raft/types.go#L289)
- XXH3 是完整性校验，不是身份认证；网络身份由组装层负责。[weighted-raft.md](weighted-raft.md#L19)

### 2. 加权 quorum、读屏障与 Apply

- 总权重为 `W`，选举、提交和读屏障均要求严格大于 `W/2`。[protocol.go](../utils/raft/protocol.go#L356)、[protocol.go](../utils/raft/protocol.go#L544)
- `Weight=0` 是 learner；正权重但 `Priority=0` 的成员可投票但不能参选。Priority 只影响选举等待时间，不改变票权。[weighted-raft.md](weighted-raft.md#L11)
- 提交只使用当前 term 的、由 `VotingReady` voter 持久确认的日志；恢复态 ACK 不贡献提交权重。
- `ReadBarrier` 每轮使用新 nonce，精确确认本机捕获的日志尾部，再等待 commit 和本机 native Apply；旧心跳/ACK/缓存 leader 状态不能授权读取。[read.go](../utils/raft/read.go#L11)
- `5,1,1` 中权重 5 的节点单独构成 quorum，另外两台不能；权重 5 节点永久丢盘时，余下两台不能自动恢复。[weighted-raft.md](weighted-raft.md#L11)、[weighted-raft.md](weighted-raft.md#L72)

### 3. Snapshot

- Raft snapshot 文件为 `CPFSRSN1` v1，外层 header 覆盖 cluster/node/config、generation、last included index/term、commit/applied、payload 长度和 checksum。[snapshot.go](../utils/raft/snapshot.go#L19)
- 捕获与 Apply 串行，要求稳定 applied prefix；文件先写临时文件、同步、校验、原子 rename、目录同步，再提交 bbolt anchor。[snapshot.go](../utils/raft/snapshot.go#L314)、[snapshot.go](../utils/raft/snapshot.go#L448)
- InstallSnapshot 分块、限长、校验 sender/term/config；最终块先验证完整 payload、发布 snapshot、恢复 native，再返回成功。成功响应不是 Append ACK 或投票，不能推进 leader commit。[snapshot_install.go](../utils/raft/snapshot_install.go#L365)、[snapshot_install.go](../utils/raft/snapshot_install.go#L460)

### 4. Authority application WAL 和 `CPFSAUS1`

- `authority.db` 保存 `authority-state-v1` 与 `authority-entries-v1`。应用条目按连续 sequence 和 previous/hash chain 排列，最多一个 pending decision，且 `Applied <= Committed <= Last`。[authority.go](../fs/cluster/authority/authority.go#L20)、[authority.go](../fs/cluster/authority/authority.go#L130)
- Raft index 与 application sequence 分离；Raft noop 不消耗应用 sequence。[weighted_authority.go](../fs/cluster/authority/weighted_authority.go#L17)
- 提交的 Raft command 才进入 FSM；应用条目和 Authority 状态持久化后调用 native Apply，native 必须使用幂等 marker 处理崩溃重放。[weighted_authority.go](../fs/cluster/authority/weighted_authority.go#L322)
- `CPFSAUS1` 当前有 v1/v2；v2 携带 complete application journal 和所有 registered domain payload。[local_snapshot.go](../fs/cluster/authority/local_snapshot.go#L19)、[local_snapshot.go](../fs/cluster/authority/local_snapshot.go#L107)
- 快照要求所有 domain participant 到齐；恢复在 tail replay 前逐域恢复，且运行中替换只能请求进程重启。[local_snapshot.go](../fs/cluster/authority/local_snapshot.go#L279)、[local_snapshot.go](../fs/cluster/authority/local_snapshot.go#L482)
- `CPFSAUS1` 的校验把共识身份硬编码为 `"weighted-raft"`，且携带 source node/旧 Raft 指标。因此它不能直接作为新引擎的 portable snapshot。[local_snapshot.go](../fs/cluster/authority/local_snapshot.go#L669)

### 5. Recovery、membership 与 compaction

- 整个 Raft WAL 缺失时会创建 `VotingReady=false` 的新身份；只有排除自身后的存活 voter 加权多数认证当前 leader/term，本机追齐并 Apply 后才能恢复投票。[types.go](../utils/raft/types.go#L321)、[recovery.go](../utils/raft/recovery.go#L46)
- 启动顺序是先恢复可选 snapshot，再重放全部 committed tail；Apply 失败会 fail closed。[types.go](../utils/raft/types.go#L574)
- 成员变更方式是新 GroupID/Generation 的离线新组；原 voter 必须先停止或隔离。现有 `raft-init` 只生成新的 weighted group，不是在线成员变更，也不是上游引擎迁移。[weighted_genesis.go](../fs/cluster/authority/weighted_genesis.go#L16)、[recovery.go](../cmd/cluster/recovery.go#L20)
- 一次性 bootstrap 在 Start 或网络准入前持久消费。[raft.go](../cmd/cluster/raft.go#L123)
- Raft WAL 只删除 active verified snapshot 覆盖的 `<=S` 前缀，保留 `S+1..last`；页回收不承诺数据库文件缩小。[compaction.go](../utils/raft/compaction.go#L351)

## 为什么不能原地替换为 HashiCorp/etcd Raft

1. **私有无损格式不兼容。** `weighted-raft.db` 的 bucket、hard state、日志编码、snapshot anchor 和 marker 都是当前包私有实现；上游引擎不会解析这些状态。

2. **上游没有当前加权多数语义。** HashiCorp Raft 的公开成员模型是 voter/non-voter/staging，etcd Raft 是底层协议核心且存储、网络、Ready 处理由调用方实现；二者原生都不提供“按每成员 weight 计算严格多数”。仓库已记录这一选型结论：[multiwriter-audit.md](multiwriter-audit.md#L18)。

3. **薄包装不能事后修正 commit。** 上游引擎会按自己的 quorum 推进 commit。若先让它提交、再由 CompactFS 过滤，已复制的日志和 FSM 状态无法无损撤回，不能形成可靠的加权确认边界。

4. **虚拟 voter 不是无缝兼容。** 把权重 `5` 展开成五个 voter，可能在票数代数上模拟 quorum，但需要多套独立 term/vote/stable storage、认证、transport 和 snapshot 配置，并重新证明同一物理故障域的持久性。它会改变成员 ID、资源开销和恢复语义，不能称为未修改上游引擎的原样替换。

5. **丢盘恢复边界不同。** 当前实现禁止一个丢失投票状态的物理 voter 立即重新计票；标准 Raft 实现通常假定 stable storage 不会丢失。等权组即使多数规则相同，也仍需 CompactFS 的 fence、追齐和 native watermark 门禁。

6. **读屏障和 native Apply 边界不同。** 上游 leader 确认或 ReadIndex 本身不保证 CompactFS 捕获的完整日志尾部已经 commit 且 native Apply 完成；需要额外包装和测试。

7. **Authority 持久模式拒绝静默切换。** 旧 journal 的 weighted 模式与新配置不一致时明确要求 fresh group。[authority.go](../fs/cluster/authority/authority.go#L82)

因此不能声称：

- 上游引擎可直接打开现有 `weighted-raft.db`；
- 修改配置即可让现有组成员切到上游引擎；
- 通过虚拟 voter 或薄 wrapper 即可无损支持 `5,1,1`；
- 原 `CPFSAUS1`/InstallSnapshot 路径可无改动迁移到新引擎。

## 可行的 fresh equal-weight / single-voter 引擎边界

当前可论证的最小范围是**计划能力**，尚未实现：

- 仅新建 group；禁止用新引擎打开旧 weighted group。
- 只接受一个 voter，或所有正权重 voter 使用相同 weight，并且 election 资格可以一一映射。
- 在适配器没有实现“正权重但不可参选”语义前，拒绝 `Weight>0 && Priority=0` 成员；`Weight=0` learner 可以映射为上游 non-voter/learner。
- 显式拒绝 `5,1,1`、其他非等权配置和无法证明故障域的虚拟 voter。
- 保留 CompactFS 的 Authority FSM、native idempotent Apply、domain watermark、writer lease/fencing 和读屏障外层门禁。
- 新引擎必须持久化 engine ID/version；旧二进制遇到新目录、新二进制遇到旧目录都必须 fail closed。
- 在线成员变更、自动日志压缩和活动 native hot swap 不作为该模式默认能力；必须继续标记为未完成或另立资格。

采用单一上游实现开始验证更现实；HashiCorp 自带更多存储/快照抽象，etcd Raft 更底层、需要自行实现 WAL/Ready/snapshot 存储边界。这是集成工作量差异，不改变二者都缺少 native weighted quorum 的事实。

## Source-neutral 离线迁移与回滚条件

以下为设计和验收条件，不是已实现流程：

1. **版本化模式。** 在 group 配置和 Authority 状态中记录 engine ID/version，例如 `weighted-v1` 与 `mature-engine-v1`；不从文件名或目录结构推断。
2. **停写与 fence。** 停止客户端访问、Data/Meta gate 和所有旧 voter，确认没有在途 proposal；旧组保持隔离，不能与新组同时获得写权限。
3. **稳定 cut。** 要求 `Last == Committed == Applied`、无 pending、所有 domain native watermark 与 Authority 水位一致；保存完整 `CPFSAUS1` v2 cut 以及必要的 native 备份。
4. **source-neutral 导出。** 复用 application journal 和 domain payload，但重封装为不宣称旧 Raft term/index 的迁移镜像；旧 engine、source node 和 source cut 只作为 provenance。不能直接安装现有 `CPFSAUS1` 外层到新引擎。
5. **新组身份。** 创建新 GroupID、递增 Generation、新 engine 配置和一次性 bootstrap；每个成员只初始化一次，并在网络准入前消费 bootstrap。
6. **启动校验。** 新组先完成 leader/quorum 屏障、Authority application head、全部 domain watermark、native 数据摘要和 lease/fencing 校验，再恢复客户端准入。
7. **回滚包。** 保留旧共识目录、旧 Authority、旧 native 元数据和必要数据快照及哈希；最好使用独立目标目录，避免新组启动时修改旧 native 文件。
8. **回滚边界。** 新组接受写入前，可停掉新组并用未改动的旧组回到迁移 cut。新组已有写入后，重启旧组会丢失新写入；只能做反向导出/再次新建组，或明确接受数据损失。不能宣称任意双向无损回滚。
9. **现有可复用先例。** `raft-init --journal` 已证明“完整应用日志导入另一个离线新组”的模式，但它创建的是新 weighted 组，不是上游引擎，也不是在线升级。[weighted_genesis.go](../fs/cluster/authority/weighted_genesis.go#L16)、[recovery.go](../cmd/cluster/recovery.go#L84)

## 测试与资格矩阵

现有 weighted 测试已覆盖 quorum、旧 ACK、空盘恢复、snapshot、InstallSnapshot、compaction、Authority journal 和运行时重启；以下新增项均**未完成**：

| Gate | 必需证据 | 当前状态 |
|---|---|---|
| G0 标签 | CLI/文档/状态明确区分自维护 weighted 与成熟上游；不再把选主实测等同成熟性 | 验收表已标注差距，产品资格未闭合 |
| G1 引擎契约 | engine ID/version、统一接口、旧/新格式互斥、错误引擎 fail closed | 未实现 |
| G2 fresh equal-weight MVP | 等权/单 voter 新组选举、提交、读屏障、snapshot/install、native Apply | 未实现 |
| G3 负控 | `5,1,1`、非等权、priority-only、旧目录、旧 bootstrap 全部拒绝 | 未实现 |
| G4 迁移/回滚 | stable cut、source-neutral 导出、新组启动、重复迁移幂等、cut 前后崩溃、pre-cut 回滚 | 未实现 |
| G5 故障资格 | term/vote/日志冲突、Apply 前后 SIGKILL、snapshot/chunk/WAL 崩溃、丢盘 rejoin、分区、fencing | 未执行新引擎矩阵 |
| G6 产品资格 | 三 Meta + RF3 Data、独立 Auth、FUSE/Afero/NBD、跨物理机与恢复后 SHA/水位 | 未执行新引擎矩阵 |
| G7 物理故障 | 掉电、torn write、控制器缓存重排、目录 fsync 失败 | 未验证；SIGKILL/loopback 不能替代 |
| G8 运营与扩展 | 默认关闭的 opt-in、监控、升级/回滚手册；在线 membership、自动 compaction 单独资格 | 未实现 |

新增测试至少应覆盖：

- 同一黑盒场景分别跑 weighted 与成熟引擎，比较 leader 变更、当前 term commit、读屏障、旧 ACK 和 native Apply 时序。
- 新/旧二进制与目录格式的正负交叉打开，确保不会被误当成空盘。
- 迁移在新组发布前后、bootstrap 消费前后、native 安装和 tail replay 各边界崩溃；重复执行必须幂等或明确失败。
- 等权三 voter 空盘恢复、`5,1,1` 拒绝、旧 voter 围栏、stale generation 和新旧组同时运行的负控。
- 三 Meta/RF3 Data/Auth 真实产品运行，验证 namespace、placement、writerlease、发号代数和数据 SHA；物理故障另设实验资格。

## 工作量与风险

以下是粗略工程估算，未实测，按熟悉仓库的单个 Go/分布式工程师计：

| 工作 | 估算 |
|---|---:|
| 引擎接口、engine/version 持久化、配置和格式门禁 | 2–4 工程师周 |
| 接入一个上游引擎，保留 ReadBarrier、snapshot、native Apply 语义 | 再加 2–5 周 |
| source-neutral 导出、离线迁移/回滚和 crash 测试 | 2–4 周 |
| 故障、产品、运营资格与报告 | 3–6 周 |
| **可信的 opt-in 等权成熟引擎路径合计** | **约 9–18 工程师周** |
| 在未修改上游引擎上支持 weighted quorum | 至少多个工程师月，且需独立共识审计；不能称为 library-only |

主要风险：

- 把虚拟 voter 或自定义 quorum fork 错标为“成熟上游引擎”。
- 上游 commit、weighted 确认和 Authority native Apply 三个边界不一致。
- 把 Raft index 当成 application sequence，或把旧 snapshot index/term 带入新组。
- 丢盘 voter 在上游模式中过早恢复投票权，破坏 term 内唯一投票假设。
- `CPFSAUS1`/bootstrap 的 source identity 和 `"weighted-raft"` 校验仍泄漏到新路径。
- 新旧组同时可达造成双写权威；迁移后错误宣称可无损回滚。
- 上游自动 snapshot/compaction 改变保留窗口和备份语义，却未单独资格化。
- `SIGKILL`、loopback 分区、bbolt 事务测试被误当成物理掉电或跨主机网络证明。

## 明确未完成状态

- 未新增 HashiCorp/etcd 依赖。
- 未引入共识引擎抽象或持久 engine ID/version。
- 未实现 fresh equal-weight/single-voter 的上游引擎模式。
- 未实现 source-neutral 导出、离线迁移或回滚工具。
- 未支持 `5,1,1` 等加权配置的成熟上游引擎。
- 未实现在线成员变更、自动 Raft WAL 压缩或活动 native hot swap。
- 未执行新引擎 conformance、产品、物理掉电或跨主机故障测试。
- 本次审计没有运行任何测试、构建、基准或网络查询。

当前可审计的准确表述仍是：**CompactFS 使用自维护、固定成员、加权 quorum 的 Raft 实现；它已有较强的功能和安全边界测试，但不属于已接入并验证的成熟上游 Raft 引擎，也不具备无迁移代价的引擎替换或旧卷兼容声明。**
