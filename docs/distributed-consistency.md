# 远端一致性与 Home writer fence

远程客户端的 `RemoteConfig.Consistency.Mode` 默认为 `strict`。`eventual` 是显式策略标记，供调用方在采用有界陈旧元数据副本时声明接受较弱的读取新鲜度；它不会改变写操作或 `fsync` 的确认边界，也不会启动本地 durable outbox。

`HomeEpoch` 与 `MinSeq` 是可选的连接门禁。strict 客户端拒绝显式 eventual 服务，eventual 客户端可以连接 strict 或 eventual 服务；未知服务模式被拒绝。服务端在 `VolumeInfo` 中通过 `HomeEpoch` 和 `MinSeq` 广播当前 authority 代与已提交序列，组装服务时可用 `ServerConfig.MetadataState` 动态返回实际可见状态；回调错误会拒绝握手。未设置回调时，`ServerConfig.HomeEpoch`、`ServerConfig.MinSeq` 提供静态 strict fence。客户端首次 `volume` 握手和断线重连都会校验：填写了 `HomeEpoch` 时必须匹配，服务端 `MinSeq` 不能低于客户端要求；不满足时返回 `ESTALE`，旧连接不会被安装为当前会话。每次成功重连会推进已接受序列下限，后续重连不能退回更低序列；epoch 变化需要重新挂载。

Go 调用方可以直接提供策略：

```go
option.WithRemote(option.RemoteConfig{
    Server: "http://gateway:7420",
    Consistency: option.ConsistencyConfig{
        Mode:     option.ConsistencyStrict,
        HomeEpoch: "meta-term-17",
        MinSeq:   9001,
    },
})
```

`mount` 和 `blk` 使用同一组配置：`--consistency strict|eventual`、`--home-epoch`、`--min-seq`，TOML 键位于 `storage.remote` 或 `block.storage.remote`。省略 fence 表示接受服务端当前代；省略模式仍是 strict。strict 的提交继续由 authority/Raft 负责，eventual 的本地提交由 HomeWriter/outbox 负责；此配置与握手接口自身不会启动复制。


## Home 事务与持久复制日志

`fs/meta.HomeWriter` 是当前已实现的本地事务原语：启动时持久化
`Domain + HomeIncarnation + HomeEpoch`，每次修改在同一个 Engine 事务内保存
bucket edits、单调 sequence 和 outbox。成功返回需要本地 `Sync`，不等待远端副本。
`HomeCommit` 分别返回 `LocalApplied`、`LocalDurable` 与完整 event；本地同步失败后
停止该 writer 的后续修改，不能把不确定结果自动重放成第二次文件操作。

Home 的进程内 owner 检查复用底层 scope 身份，每次事务还重新验证持久身份和序列。
底层持久引擎仍由调用方独占；这些检查不能隔离网络分区中的另一台主机。
切换 Home 必须先停止并隔离旧 writer，再通过显式离线恢复安装新代数；打开不同代数
不会自动接管旧数据库。已有 Namespace 但缺少 Home 标记的数据库也拒绝直接加入新流，
需要明确的快照引导；检查包含 catalog 中所有命名空间，即使默认空间尚未初始化，
也不能遗漏其他空间已有的基线。否则从 event 1 开始的日志缺少初始数据。`HomeWriter.Close`
仅释放 writer，不关闭调用方借出的 Engine。

`fs/replica.HomeEngine` 把该事务适配为 Namespace 使用的 `meta.Engine`。
它不暴露 `AsyncUpdater`：只有本地 Sync 成功，Namespace 才发布 RAM 索引；
读、写、屏障、快照和关闭使用同一准入锁。不确定提交或 Sync 失败后拒绝继续操作，
必须先停止导出再重开恢复，不能在旧 RAM 上继续写。
构造成功后它拥有底层 Engine，`Base()` 仅借给后台 outbox 记账和协调捕获；
调用方先停止这些借用者再关闭 HomeEngine。`Position()` 是引擎持久游标，
采样可见状态时仍需等待 Namespace 的 RAM 发布。
`Namespace.ViewPublished` 提供此冷路径门禁：等待已接收修改完成 RAM 发布后采样，
普通 Lookup/GetAttr 仍沿原有 RAM 路径，不需要取得该门禁。

outbox 保存独立 Engine bucket 记录，按长度编码的 domain 隔离事件和每个副本的 ACK。
事件 ID 绑定 domain、incarnation、epoch、sequence，XXH3-128 校验精确 payload。
`ApplyMutationEvent` 同一事务提交 edits、代数、连续 sequence 与事件摘要；重复和并发
重复不会重放 edits，但仍必须完成 Sync，避免首次 Sync 失败后被重试错误确认。
这套序列与 strict authority 的全局 sequence 分开；strict 原有跨 domain 跳号语义不变。

Home 默认最多保留 256 MiB 的编码 outbox，可通过 `HomeConfig.MaxPendingBytes` 设置。
超限事务完整回滚并返回 `ErrMutationBackpressure`，不得丢弃事件继续写。
一个副本 ACK 不删除事件；`Outbox.Prune` 只在调用方提供的完整副本集合均已确认后，
按有界批次回收。落后于回收水位的副本返回 `ErrMutationSnapshot`，必须安装快照。
每个事件 payload 最多 32 MiB，为现有 64 MiB RPC 的 JSON/base64 封装留出空间；
每页最多 4096 个事件，并受 64 MiB payload 总量限制。
支持 `RangeReadTx` 的引擎按 domain/sequence 定位下一页，追平靠后事件时不再重复扫描
保留的前缀；自定义引擎未提供 Range 时保留 ForEach 回退。实际耗尽但还没到持久 Head
会报告日志缺口；正常达到页条数或字节上限不误报缺口。返回的 payload 独立拥有。

`InitMutationReplica` 在接受第一个事件前持久绑定目标 Home，sequence 为 0 时也拒绝
不同代数。它拒绝向已有、尚未加入复制流的 Namespace 直接覆盖事件。
`ReadMutationPosition` 只读取当前位置，本身不保证新一次 Sync 或 Namespace RAM 发布；
对外声明 durable cursor 的服务必须先完成自己的持久化和发布屏障。

`metadata.changes` 继续只负责 FUSE 缓存失效提示，不是持久 outbox，也不参与提交确认。
`fs/replica.EventualSender` 已通过现有明文 HMAC WebSocket RPC 接通投递，endpoint
可填写 HTTP(S) 或 WS(S) base URL。每个 peer 最多一个事件在途，构造时不启动后台任务；
调用方显式执行 `Run` 或 `CatchUp`，停止并等待 sender 后才能关闭借用的 outbox Engine。
连接 status 只核对身份与游标，不能代替事件 ACK。回复丢失后重送同一事件，只有精确匹配
event ID、hash、Home 代数和目标 replica 的持久 ACK 才推进源游标。即使没有新日志，
sender 也检查副本是否丢盘回退；配置捕获回调时自动安装同代数快照。坏 ACK、身份/顺序错误仍停止交付，不能以恢复绕过。

`EventualReceiver` 使用固定的 Meta 服务 AK/SK 身份，拒绝用户、混合角色和其他空间；
只接收指定 Home。status 先完成 Sync，不能广告上次 Apply 后尚未确认持久的游标。
该 receiver 目前是复制专用引擎，不维护已打开 Namespace 的 RAM 索引。
Meta 命令已接入 Home、复制专用副本及同代数在线快照恢复；副本文件服务与 Data
manifest 的异步复制仍按后续步骤接入。

## 离线命名空间快照

`meta.CaptureMutationSnapshot` 与 `meta.InstallMutationSnapshot` 是独立库原语，
没有独立 CLI 子命令；下述在线恢复复用这些原语。快照覆盖整个 namespace DB：默认空间、
持久 catalog、全部命名 scope、文件格式、历史、xattr 和未知业务扩展。它不包含
placement、Auth 数据库或 Data 对象，安装结果不能用于自动提升或直接提供文件服务。

捕获前必须停止所有导出，或由协调方 quiesce 全部文件服务并排空 staged/backend 写入，
并在源 Sync 到捕获结束期间独占写者。源 Home marker、sequence 与业务 KV 来自同一
View，不能分别读取游标和数据库再拼成快照。`HomeEngine.CaptureMutationSnapshot`
使用一次 Home 准入锁完成捕获并等待输出 writer 返回；它自身不协调 core/RAM 发布。
应先写本地文件、完成捕获并释放门禁，再传网络，不在 Home 锁内等待网络。
借用的 reader/writer 都由调用方关闭；捕获错误后的任何部分输出都应丢弃。
context 在 I/O 调用之间检查；任意阻塞 reader/writer 的中断仍由其拥有者负责。

镜像采用确定的版本化二进制 record 流，bucket/二进制 key 有序，末尾校验记录数、
完整字节数和 XXH3-128。XXH3 覆盖 header、records 与 footer 的计数/长度，
仅排除最后 16 字节摘要；它负责完整性，传输身份仍需 HMAC。
默认限额为完整流 1 GiB、100 万 records、4096 buckets；调用方可显式提高总量上限。
硬上限为 1 TiB、`min(2^24, MaxInt/256)` records/解码 manifest slots、65536 个业务 buckets；
解码 slots 在整个 catalog 间共享预算，防止稀疏索引或历史引用绕过记录条数限制。
单 record 不超过 native 当前 bucket/key/value 上限，即 65535 字节、1 MiB、64 MiB
加 13 字节 framing，与 mutation event 的 32 MiB 上限独立。
`MutationSnapshotInfo` 返回版本、Home 身份、sequence、records、完整 Bytes 和 XXH3。

安装只接受同一 Home 代数和**尚不存在的新目标路径**，拒绝覆盖文件、目录或符号链接。
记录先写同文件系统上的私有 staging，完整校验全部 catalog/scope、格式、历史和引用，
拒绝原始缓存依赖、未消费历史 journal、未知版本/codec、乱序、超限、截断和尾随字节。
Home/outbox/ACK/applied/strict 与旧 snapshot receipt 等复制账本不会被复制；目标同一
事务写入 `replica cursor=S` 和精确的 snapshot receipt，然后 Sync、Close、重开校验，
最后 NOREPLACE 发布并同步目录。成功后 `InitMutationReplica` 可识别该基线，
下一条正常事件必须为 `S+1`。receipt 不替代逐事件去重账本，也不自动推进源 ACK。
当前一个快照绑定整个 DB 的单一、未加 scope 的 Home；多 Home domain 或 scoped 复制账本
会被拒绝，不能把一条流的 sequence 冒充整个共享库的恢复位置。

必须同时检查 `MutationSnapshotInstallResult` 和 error：`Published=true` 表示已经
发布目标路径；后续目录 Sync 失败会返回 `Published=true, Durable=false`，目标必须
保留并检查恢复，不能把 error 当作“未发布”再覆盖。`Durable=true` 才表示安装持久边界
完成。`ReadMutationSnapshotReceipt` 只读回安装身份，不隐式 Sync，也不证明新的持久边界。
源端 Sync 失败会毒化 Home；输出失败或非法快照不会让本来正常的 Home 停止写入。

源端已有持久签发/确认原语：`IssueSnapshot` 保存每 peer 的精确 Info，但不推进 ACK；
`PendingSnapshot` 在读取后 Sync 成功才返回待确认镜像。传输方核对认证目标的持久
receipt 后，`AckSnapshot` 将 ACK 与 confirmed 同事务写入并 Sync；confirmed 保留供
丢回复或源 Sync 失败后重试。相同序列只能对应同一镜像；可以重新签发同一镜像恢复
没有新写入时的丢盘副本。offer 控制记录不会被打入镜像。

在线恢复按这些边界接线；完整 receiver gate 覆盖安装和 Apply/Sync。不能仅凭 status 的 sequence 跳过日志，
也不能在丢失安装回复后发送快照覆盖范围内缺少去重记录的旧事件。

`replica.OpenReplicaStore` 提供稳定的复制专用 Engine 与可恢复安装入口，支持 native、
bbolt。调用方须一直持有活动路径外的 writer 锁，并在更换时串行完整 Apply/Sync。
安装先持久记录 intent，再在同文件系统私有 job 内构建候选；实际 Info 必须与声明全等。
随后关闭旧引擎、单次 EXCHANGE 并同步两个父目录，重开验证后才返回 Ready/Durable。
交换后的 `job/database` 保留旧库。启动先恢复 intent，再调用普通 Open，活动路径缺失或
无法识别时保留现场并拒绝初始化；已交换的安装只向前完成。精确 receipt 的重复安装
不读取新流、不覆盖后续 tail。在线 receiver 复用此入口，不提供副本文件服务。

## 在线快照重建

[双 FUSE 与两机 Gateway 验收](eventual-meta-snapshot-validation-20261117.md)已通过：
空盘重建、精确 receipt、S+1 续传及停机完整业务 KV 比对。

显式 eventual Meta 默认启用：新 peer 缺少已回收尾部，或原 peer 丢盘导致游标回退时，
sender 自动请求当前 Home 的完整 namespace 快照。固定代数、目标 ID 和专用 HMAC 身份
保持不变；跨代数恢复仍需隔离旧 Home 并显式操作。

源端先取得 maintenance serial，quiesce 全部命名空间并排空 backend/staging/journal，
再在 Home 准入内捕获同一 S。捕获完成立即释放全部存储门禁，网络只持不可变文件；
前台提交继续产生 S+1。所有 peer 共用一份源 spool 配额，单 peer 最多一个交付在途。
初次快照捕获会短暂阻塞写入，传输无需等待客户端确认，常规增量复制不捕获快照。

`eventual.snapshot.begin/chunk/commit` 复用现有 HMAC WebSocket，单块最多 1 MiB，
严格校验 token、Home、offset、长度与总字节预算。目标每次只保留一个上传，新的 begin
可以替换未完成上传；半流不发布。完整验证、原子交换、目录同步和重开完成后才返回
精确 Info 的持久 ACK。重复 begin 若已有同一 receipt，直接确认并保留后续 tail。

安装回复丢失时，源先以已持久签发的 Info 查询 `eventual.snapshot.receipt`；只有
Home/目标/version/完整 Info 全等、目标序列位于 [S, source head] 才确认源 ACK。
这个查询先于旧游标的 outbox 读取，防止重发快照覆盖范围内缺少去重记录的旧事件。
流丢失可重新捕获并传输，源进程重启只需持久 offer，无需恢复临时文件。

默认单份快照上限 1 GiB、总时限 10 分钟；`--replica-snapshot-bytes`（最多 1 TiB）与
`--replica-snapshot-timeout` 分别调整，源和目标应配置相容的字节上限。单块 RPC 仍受
`--replica-timeout` 限制，commit 的安装阶段使用快照时限。记录/解码槽默认上限 100 万，
业务 bucket 默认 4096；仅提高字节参数不会提高这两个库级限制。

停止顺序为：封闭并等待 capture → 关闭文件服务及 core → 取消并等待 sender/retention →
关闭 reader、清理源 spool → 关闭 Home。目标先停止 RPC/socket 并 join，再关闭 receiver
与 ReplicaStore，最后释放稳定 writer 锁。正常退出只清理自身临时文件；进程强杀可能
留下私有 spool/job。安装保留的旧 `job/database` 由运营方在核验后回收，不自动删除。上传清理失败后
封闭新上传分配并报告路径，status/已安装 receipt 仍可查询，避免继续累积临时镜像。
存储/发布结果不确定时拒绝继续使用旧句柄，重开服务按 intent 向前恢复。

```mermaid
sequenceDiagram
    participant H as Home / RAM
    participant O as durable outbox
    participant G as Gateway / HMAC WS
    participant R as ReplicaStore
    H->>H: quiesce + capture S
    H->>O: persist exact offer
    Note over H: release storage gates; writes continue at S+1
    H->>G: begin + bounded 1 MiB chunks
    G->>R: validate + durable intent + EXCHANGE
    R-->>G: exact durable receipt
    G-->>H: install ACK / receipt probe
    H->>O: persist peer ACK=S + confirmed
    O->>G: deliver S+1 onwards
```

回归覆盖 native/bbolt 的确定镜像、多 scope 与未初始化默认空间、原始 xattr/历史、
真实关闭重开及 S+1；损坏流包括重新计算摘要后的乱序/重复/非法控制记录。
发布不确定性测试在真实 rename 后注入 publisher 错误，确认目标和 receipt 保留；
这不等于介质故障或断电测试。全仓纯 Go test/vet/build 和 meta/replica/server race 已通过。

## 显式启用 Meta 异步复制

默认启动方式仍使用 strict。对新卷，在 `server meta` 显式设置
`--meta-consistency eventual` 才选择 Home/outbox 路径，不启动 Meta Raft；独立 Auth、
Data 的 RF3 对象提交和现有用户隔离保持各自原有边界。当前一个 Home 管理整个共享
namespace DB，catalog 和所有 scope 使用同一有序流；按 namespace 分配不同 Home 的
路由尚未实现。

沿用[部署文档](weighted-deployment.md)生成的同一集群角色凭据及独立 Auth/Gateway/Data。
Home 和副本都使用同一份 Meta 源身份材料，但使用不同元数据目录。已有无 Home 标记
的卷不能直接改模式。本例中两个 Gateway 已组网，副本只监听私网，由 owner Gateway 转发：

```bash
# 主机 B：仅接收复制，注册为固定 follower 服务 meta-copy。
cpfs server meta --cluster-config credentials/meta.json \
  --meta-consistency eventual --replica-only --replica-id meta-copy \
  --listen 127.0.0.1:7412 --port 7412 \
  --metadata /srv/compactfs/meta-copy --metadata-engine native \
  -gw http://127.0.0.1:7420

# 主机 A：Home；peer 地址经接入 Gateway 到达 B 的固定服务。
cpfs server meta --cluster-config credentials/meta.json \
  --meta-consistency eventual \
  --replica-peers meta-copy@http://127.0.0.1:7420/v1/services/meta/meta-copy \
  --listen 127.0.0.1:7410 --port 7410 \
  --metadata /srv/compactfs/meta-home --metadata-engine native \
  --external-auth --auth-server http://127.0.0.1:7420 \
  -gw http://127.0.0.1:7420

cpfs mount --foreground --server http://127.0.0.1:7420 \
  --cluster-credentials credentials/client.json --consistency eventual \
  --client-metadata-cache-ttl 1s ~/mnt/cpfs
```

复制接口只接受固定 Meta 服务身份；它不依赖用户 Auth 查询。Gateway 的默认文件入口
仍只选择 Home；`/v1/services/meta/meta-copy/v1/control` 可达复制接口，但不能读取文件。
region 可省略。peer 也可以直接填写私网 HTTP/WS base URL，或填写已由 Nginx 终止 TLS
的 HTTPS/WSS 入口。控制认证继续用 HMAC，事件完整性用 XXH3，不在复制层引入证书管理。

参数可写入 `~/.compactfs/meta.toml`、`meta-PORT.toml` 或显式 `-c` 文件，按已有配置层次覆盖。
Home 示例：

```toml
[meta.replication]
consistency = 'eventual'
peers = 'meta-copy@http://127.0.0.1:7420/v1/services/meta/meta-copy'
backlog_bytes = 268435456
retry = '1s'
timeout = '10s'
snapshot_bytes = 1073741824
snapshot_timeout = '10m'
```

副本实例改为 `replica_only = true`、`replica_id = 'meta-copy'`，并且不设置 `peers`。
多个 peer 用逗号分隔，ID 唯一且不能等于 Home 源身份；Home 至少配置一个 peer。
Home epoch 绑定集群 incarnation、源服务身份及 AuthEpoch，重启保持不变。

Home 的 `/replicationz` 返回本地序列、outbox 字节与回收水位、每个 peer 的 ACK 和终止错误。
这些诊断值分别采样，不是跨字段事务快照。后台只按完整配置 peer 集合的最小 ACK
有界回收；离线 peer 不会被自动移出集合。积压满时修改完整回滚并返回 `EAGAIN`；
不确定提交返回 `EIO`，不能作为安全重放信号。`fsync` 等待 Home 本地持久化和已有 Data
确认边界，不等待 Meta 副本 ACK；这意味着 Home 整盘丢失可能损失尚未复制的元数据尾部。

```mermaid
flowchart LR
    F[FUSE / Afero / blk] -->|共享 files 客户端；可选 RAM 缓存| G[Gateway]
    G --> H[Home：Namespace RAM]
    H -->|同一本地事务| W[元数据 WAL + outbox]
    W -.->|后台 HMAC WS；经固定 Gateway 服务路径| R[复制专用副本]
    R -->|持久 Apply 后 ACK| W
    H -->|现有 RF3 对象提交| D[Data 池]
    H --> A[独立 Auth]
```

本机回归已覆盖 native/bbolt 的真实网络离线写入、追平和副本重启，并核对停止重开后
完整 Namespace、VolumeID、sequence 与三份 Data 对象。另用独立 Auth 的真实 HTTP RPC
覆盖多空间、多 AK、同路径隔离和在线新增空间，完整 Home 流重放后逐空间校验。
这些是功能与确认边界回归，尚不是跨机性能结论。
[真实双 FUSE 验证](eventual-meta-fuse-validation-20261117.md)另行记录跨挂载的拓扑、硬链接、
xattr、完整内容读回，以及副本离线/强杀/同库重启后的最终 ACK；测试挂载均已正常卸载。
[双机 Gateway 验证](eventual-meta-crosshost-validation-20261117.md)使用真实网卡与固定 follower
路径，最终 sequence/ACK/回收水位 118、outbox 为 0；停机后包含非 UTF8 xattr 的全部原始
namespace KV 摘要一致。此轮 RF3 Data 均在源机，没有测试副本文件服务、快照重建或吞吐。
首轮 SSH banner 混入 JSON 的工具失败保留，修复后使用新目录完整重跑通过。

双机 Gateway 回归工具只使用新建目录，SSH 仅部署和管理测试进程，复制走网卡上的
HTTP/WS。需要两机免密 SSH、Python3 和可用端口；本机须有满足 go.mod 的 Go 工具链。
`--source-sha` 必须与干净产品构建及当前 HEAD 一致，远端不需要编译产品：

```bash
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
python3 -B scripts/verify-eventual-cluster.py --binary bin/compactfs \
  --source-sha "$(git rev-parse HEAD)" --work-root /data1 \
  --remote-host root@192.168.41.100 --remote-address 192.168.41.100 \
  --local-address 192.168.68.254 --port-base 18100 --files 4 --mib 1
```

工具保留每次尝试的 JSON、日志、凭据和数据库，不删除已有数据、不操作现有挂载。
报告核对 NIC/loopback socket 归属、离线期间本地提交、强杀后追平、完整读回和停机后
原始 namespace KV 摘要；它不挂 FUSE，计时只用于功能诊断。

## outbox 分页短基准

2026-11-17，Go 1.26.0、linux/amd64、Xeon Platinum 6336Y，`-cpu=1`。
每个引擎在独立 TempDir 保存并 Sync 20 万条事件，计时内只读取热缓存中的一条事件页；
不写文件数据、不传网络、不运行 FUSE、不清宿主页缓存。两条路径共用同一个持久引擎，
ForEach 控制只隐藏可选 Range 接口；准备、Sync 与关闭均在计时外。每格仅 10 次，
用于验证扫描工作量，不代表稳定延迟、文件吞吐或 XFS 对比。

| 引擎/路径 | after | ns/op | records/op | B/op | allocs/op |
|---|---:|---:|---:|---:|---:|
| native Range | 0 | 8,999 | 1 | 2,160 | 47 |
| native Range | 199984 | 8,834 | 1 | 2,160 | 47 |
| native ForEach | 0 | 8,577 | 1 | 2,120 | 45 |
| native ForEach | 199984 | 14,609,168 | 199985 | 2,120 | 45 |
| bbolt Range | 0 | 9,124 | 1 | 2,400 | 53 |
| bbolt Range | 199984 | 8,724 | 1 | 2,400 | 53 |
| bbolt ForEach | 0 | 8,376 | 1 | 2,456 | 53 |
| bbolt ForEach | 199984 | 7,359,859 | 199985 | 2,456 | 53 |

复现：

```bash
CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^$' \
  -bench '^BenchmarkMutationOutboxReadBacklog$' -benchmem -benchtime=10x -count=1 -cpu=1
```

测量基于父提交 `f5ff6d3` 加本步 Range 变更；测量时 `eventual.go` SHA256 为
`e348b0f761f344afede92f3f39e6d49bd933db9674f3a74910e39f98700bb06f`，
`eventual_range_test.go` 为
`956ae612d35013d08d591bf1e3a6cfc6b116810bdeb1556172f2370a3f35ca45`。
native/bbolt 的晚页、payload 所有权、缺失中间/末尾事件、正常截页与无 Range 回退均有回归。

## 分步目标与验收

目标是保留本机 RAM 元数据读取路径，让一个 Home 负责命名修改、本地持久日志负责恢复，
后台副本最终追平；故障恢复不能依赖客户端同步确认缓存失效消息。
每一步独立提交，以当前实现和测试为准：

- [x] 客户端显式 consistency/epoch/sequence 门禁及重连不回退。
- [x] 本地原子 Home/outbox、按域隔离、积压反压、ACK 后有界回收。
- [x] Namespace HomeEngine 适配、本地持久后 RAM 发布、快照和关闭所有权。
- [x] 后台 HTTP/WebSocket 投递、重复/断线/重连故障回归（真实回环网络，尚非跨机）。
- [x] Meta 命令运行时、可见序列采样、Gateway 固定副本路由与状态诊断。
- [x] 同代数完整 namespace 的离线快照捕获、新目标安装、持久 receipt 与 S+1 续传原语。
- [x] 同代数快照在线传输/幂等安装 ACK、落后日志与丢盘副本自动重建（[实机验收](eventual-meta-snapshot-validation-20261117.md)）。
- [ ] 明确隔离旧 Home 后的跨代数恢复，以及 placement/Auth/Data 的协调恢复。
- [ ] Data 后台冗余复制与修复、网关跨 region 路由。
- [x] 本机多进程与真实双 FUSE 挂载的离线写入、强杀副本和同库重启追平。
- [x] 双机网卡/Gateway 副本故障回归及停机后的完整 namespace KV 比对（不含 placement/Auth/Data）。
- [ ] 与现有本机基准对照，分开记录本地持久、后台复制与端到端延迟。

不做无隔离自动双主；副本尚未接入 Namespace RAM 发布与 placement 一致捕获前，
只接收复制，不提供可切换的文件读写服务。现有 strict/Raft 路径继续独立运行。
