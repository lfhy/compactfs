# 项目结构评审：2026-11-10

通用加权Raft归`utils/raft`，具体元数据复制适配归`fs/replica`，公共配置归顶级[conf](../conf/AGENTS.md)。
CLI按顶层命令分包，根cmd直接注册各包的实际命令；共享组件继续在cmd中单向复用。
下文第三步的规模和验证保留`f9e9575`时的快照，不作为后续迁移的测量结果。
存储、协议和共识继续由公开业务包实现，不增加顶层service层或转发包。
带提交号的前五步保留当时的包名与规模快照；当前集群目录族见第六步，诊断与文件语义边界见第七步。
当前导航见[目录地图](../codemap/directories.md)和[包依赖图](../codemap/architecture.md)。

## 评审起点

初始审查依据`65a7953`源码与生产导入关系，当时各目录直属非测试Go文件规模为：

| 范围 | 生产文件/行数 | 当时发现的职责耦合 |
| --- | --- | --- |
| `cmd` | 64 / 14,530 | CLI、共享存储配置与所有集群进程组装同包 |
| `fs/meta` | 19 / 6,567 | 本地事务包导入具体Authority和集群空间规则 |
| `fs/clustermeta` | 14 / 3,987 | 通用Raft、应用日志、门禁和恢复材料同包 |

计数按对应提交的直属非测试Go文件计算，包含注释、空行和平台变体，
只用于说明职责集中度，不作为性能指标。初始cmd计数以`git show 65a7953`核对，
不能用后续已拆分的42行入口代替。

## 第一步：通用加权Raft

`dfaea37`将协议、持久WAL和生命周期实现迁入公开`utils/raft`；业务层直接使用
`raft.Config/Member/Request/Response`，不保留原核心API转发。
`fs/clustermeta`保留应用seq/hash/domain、Authority门禁与native水位适配，Auth继续复用。

核心拥有自己的错误，Authority在边界转换。[weighted_genesis.go](../fs/cluster/authority/weighted_genesis.go)
通过有界`raft.InitializeFromCommands`导入opaque命令，不公开数据库或hard-state。
Raft index与应用seq仍独立；Authority镜像保存完整应用日志，不冒充Raft snapshot。
原协议、确认边界及恢复态节点不能自行恢复投票权的规则不变。

## 第二步：具体复制适配与空间规则

`9e3bb84`将真实`meta.Engine`适配实现迁入[fs/replica](../fs/replica/engine.go)：

```text
core / option / local exports → meta
replica → meta + clustermeta
cmd/cluster / clusterbackup → replica
meta / cluster / clusterauth → namespace
```

确定edits、原子应用及native marker留在[meta/replication.go](../fs/meta/replication.go)，
由适配器负责注册状态机、屏障与提交。edits和marker仍同事务持久化，应用序号允许跨域和abort跳号；
适配器拥有base，Authority由组装方关闭。名称和opaque ID纯规则归[fs/namespace](../fs/namespace/identity.go)，
本地core、option和导出不再传递引入cluster、clustermeta或Raft。

## 第三步：命令职责子包（f9e9575 快照）

根[cmd/commands.go](../cmd/commands.go)只保留42行生产入口，仍向`main.go`与worker进程提供
`cmd.Main`。命令注册使用子包返回的真实command，所有CLI命令、别名及参数不变；帮助按职责组显示。

| 当时包 | 生产文件/行数 | 实际职责 |
| --- | --- | --- |
| `cmd` | 1 / 42 | 实际flags schema、全局预处理与命令注册 |
| `cmd/config` | 6 / 635 | 路径、单位、URL、全局`-gw`、分层配置、私密文件发布 |
| `cmd/storage` | 28 / 5,241 | 本地命令及共享backend、metadata、codec、runtime组装 |
| `cmd/cluster` | 36 / 8,855 | 分布式CLI、Meta/Auth/Data/Compute/Gateway进程与管理生命周期 |

依赖单向为`cluster → storage → config`，cluster也直接使用config，子包不回导根cmd。
`cmd/cluster`使用包名`clustercli`，与协议身份包`fs/cluster`区分。

[storage.Profile](../cmd/storage/profile.go)保留CLI字段私有，只公开实际flags、验证、runtime构造、
资源Budget和命名空间借用视图。ForNamespace继续隔离raw owner路径、缓存和资源预算；
共享backend、native Engine及外层writer锁仍由进程owner关闭。
`OpenWithCodec`在任何验证前接管closer，早失败也恰好释放一次。
`BackendConfig.Open`仅打开对象后端，`storage.Open`拥有完整core组装与关闭顺序。

[conf.ServiceConfig](../conf/service.go)在绑定全部实际flags后识别布尔参数，再选择公共和
端口实例文件；supervisor复用同一选择器和真实Meta schema，不复制解析器。
全局`--metadata -gw`作为值、`--`字面尾部、配置输出命令、显式缺失文件与CLI覆盖语义均保留。
进程共享状态锁的实际实现迁入[utils/state_lock_unix.go](../utils/state_lock_unix.go)，
父utils仍只依赖标准库。

空间、账号、预算、引用根、backup与共识激活保持同一个cluster生命周期单元，未拆成互相回调的空包。
Meta先撤下文件入口并取消、关闭namespace cores，再停Raft Apply，最后关闭其借用的native数据库；
Auth先Drain RPC，再停Raft Apply并关闭账号数据库。
白盒测试随实现迁移，根Main别名测试留在根；配置外部测试使用真实storage schema，避免测试回导循环。

## 第四步：顶级公共配置

`581013b`将公共配置的真实实现迁至`conf`，生产依赖只包含配置解析、TOML与utils，
不导入命令、存储或算法。路径、容量单位、URL、全局`-gw`、服务分层配置与私密发布行为沿用原实现。
`cmd/config`随后用于实现CLI的config命令；公共配置调用方直接导入`conf`，没有旧API转发。

## 第五步：一个顶层命令一个包

当前根cmd直接注册21个顶层命令。mount/setup/service/umount、blk/array/history/worker、
quota/format/backup/compact/rebuild/metadata/config/stat/log/sync以及server/auth/gw各自拥有包。
命令包拥有实际Init/Run，不相互生产导入；new/mkfs、unmount、usage/stats、cfg仍是原命令的别名。
server内部的Meta/Data/Compute及其空间、预算和备份保持同一生命周期单元。

| 共享包 | 实际职责 |
| --- | --- |
| `cmd/storage` | Profile与实际flags、backend/metadata/codec和core构造、namespace借用视图 |
| `cmd/cluster` | HTTP/WS连接所有权、发现注册、认证Raft传输和离线材料组装 |
| `cmd/automount` | mount/setup/service复用的crontab管理和参数保留 |
| `cmd/control` | stat/log/sync/umount复用的挂载控制接口客户端 |
| `conf` | 公共配置原语及解析、配置文件选择与持久发布 |

这些组件包有实际实现，不注册命令、不回导具体命令包。backup/compact/rebuild分别实现各自控制流，
没有按命令名分支的通用Command，也没有只为转发Run而建的命令包。
命令原有参数、配置优先级、锁与资源释放顺序由现有回归验证；拆分本身不产生吞吐结论。
当前文件与指南见[目录索引](../codemap/directories.md)。

## 第六步：集群组件目录族

七个已有集群包的真实实现归入 `fs/cluster`，直接使用各子包，不保留旧路径转发或类型别名：

| 原路径（迁移前快照） | 当前公开包 | 实际职责 |
| --- | --- | --- |
| `fs/clusterauth` | `fs/cluster/auth` | 持久身份/空间/AK、撤销与精确STS |
| `fs/clustermeta` | `fs/cluster/authority` | Meta/Auth共用应用WAL、quorum门禁与Raft适配 |
| `fs/clusterstore` | `fs/cluster/placement` | RF3选址索引、修复与再均衡 |
| `fs/clusterfs` | `fs/cluster/files` | 共享远程core.Access与文件服务 |
| `fs/clusterbackup` | `fs/cluster/backup` | 协调三库及单空间备份与离线恢复 |
| `fs/clusterdata` | `fs/cluster/data` | 对象HTTP流、校验与签名回执 |
| `fs/clustergateway` | `fs/cluster/gateway` | 对等发现、租约与流式路由 |

父包 `cluster` 仍直接实现基础 RPC、身份、STS、Registry 和持久门禁；它不导入业务子包。
`authority` 反映 Meta 与 Auth 共用应用日志和门禁的职责，两个服务仍组装独立共识组。
`placement` 和 `files` 分别表达对象布局与文件语义，避免把网络文件入口误作元数据引擎。
`fs/meta`、`fs/replica`、`utils/raft`、`codec/cluster` 保持位置和原有职责。

本步只迁公开路径和包名，调用方直接更新导入；网络字段、持久schema版本、确认边界和部署命令保持。Auth新编码的Gob类型描述会随包名变化；旧WAL继续校验并重放原payload，直接打开旧库不改写原记录，不能将本步描述为全部编码字节相同。
当前结构见[目录与导入映射](layout.md)；历史JSON、版本、测量值与已观察事件继续保留原样。
本步验证见[集群包归拢回归](cluster-layout-validation-20261110.md)，绑定干净提交、旧Auth持久数据及真实两机故障恢复。

## 第七步：诊断服务与文件语义边界

诊断服务初次拆分时名为 `fs/diagnostics`，后续直接迁至 `fs/stat`，不保留旧包转发。
[fs/stat](../fs/stat/README.md)真正拥有Unix socket路径、HTTP端点、pprof及请求生命周期，
通过Source借用core的StatsSnapshot、Logs和Sync。core只保留统计、原子计数和有界日志ring，
不反导诊断包，不再持有HTTP listener或pprof服务。

Access/DataFile继续定义在core，本步没有再造接口分组包。必需Access删除StartDiagnostics和
RecordFuseMetadata；core保留实际计数方法，FUSE在构造时发现可选观察器，远程Client删除空实现。
FUSE Mount只挂载并等待就绪，NBD/Afero也不隐式监听。CLI由[storage.Export](../cmd/storage/export.go)
在FUSE Mount或NBD开始serve前显式启动本地诊断；挂载与诊断均成功后才发布就绪。
诊断启动失败不进入挂载，FUSE失败由Export.Close清诊断；远程Export保留不建本地socket的行为。

诊断Server拥有listener、context和全部已准入handler；Close停止准入、取消请求、关闭连接并join，
组装方随后才能释放被借用的引擎。Export串行启停，保留底层closer的重复调用语义、不额外缓存结果；
这不代表实际Client.Close会重试。SDK显式Listen/Close。
CLI socket定位、JSON字段和同步边界保持；挂载位置/开始时间由诊断响应管理，不回写core。
本步不改变backend/meta/chunk/cache的共享职责，也不从包边界整理推导吞吐提升。

后续 `dcd447e` 修复 raw 路径只读 Read/Flush/Close 新建常驻写状态的问题，保留首次 writer
排序及恢复队列的 local/backend 确认；`f118a21` 将逻辑配额释放放在 namespace 删除成功后，
覆盖无引用及压力同步提前返回。旧产品对照与最终 FUSE/NBD 证据见
[core 边界验证](core-boundaries-validation-20261110.md)。

## 保持的边界

- FUSE、NBD、Afero共用`core.Access`，远程`files.Client`实现同一接口。
- `codec/cluster`管理远程压缩，`codec/worker`管理独立算法进程；算法包不依赖fs。
- Gateway发现用于寻址，Meta Registry负责容量与placement，发现不代替领导授权。
- 协调备份仍由`backup`跨库捕获，统一quiesce、authority barrier与对象保护未改变。
- 父`utils`仅依赖标准库，独立`utils/raft`使用bbolt/XXH3。
- 生产`meta/pebble.go`与实验`meta/pebble/`保持明确区分。

`65a7953`此前已删除cmd重复的Data授权对象、receipt编码、响应证明与签名header，直接复用
`fs/cluster/data`公开规范，身份与Issuer策略仍由组装层提供。
本轮是职责和依赖整理，没有据此宣称吞吐或延迟提升；历史基准JSON保持原值。

`f9e9575`阶段已通过`CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`与纯Go构建，
以及`CGO_ENABLED=1 GOWORK=off go test -race ./cmd/... ./utils`。
配置优先级、字面参数、早失败资源清理、原子发布和跨进程状态锁回归随职责迁入新包；
目录指南覆盖、实际生产依赖和Markdown本地链接也已核对。

该阶段提交后的精确构建与真实两机故障回归见[结构调整验证](structure-validation-20261110.md)，
包括完整/仅authority丢盘重建、换主和RF3修复；原始失败尝试一并保留。

顶级conf与逐命令拆分后的最终检查和两机复验见[命令包验证](command-layout-validation-20261110.md)。
