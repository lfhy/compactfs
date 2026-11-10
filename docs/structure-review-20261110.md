# 项目结构评审：2026-11-10

建议按依赖边界分步调整：先移出本地元数据中的具体复制适配器，再分离命令与服务运行逻辑，
之后提取通用加权 Raft。现有 `core`、三种导出、codec 和缓存分层继续保留。

本页依据 `65a7953` 源码和 `GOWORK=off go list` 的生产导入关系。
以下目标包均是建议，尚未迁移；当前结构见[目录地图](../codemap/directories.md)和
[包依赖图](../codemap/architecture.md)。

## 当前问题与证据

| 范围 | 当前规模 | 实际问题 |
| --- | --- | --- |
| `cmd` | 64 个生产 Go 文件，14,530 行 | 命令解析与服务生命周期、空间管理、共识组装交织 |
| `fs/meta` | 19 个生产 Go 文件，6,567 行 | 本地事务包依赖具体 Authority 和集群空间规则 |
| `fs/clustermeta` | 14 个生产 Go 文件，3,987 行 | 通用 Raft、应用日志、门禁和恢复材料共处一包 |

计数为各目录直属非 `_test.go` 文件，包含注释、空行与各平台变体；用于评估职责集中度，
不作为性能或代码质量指标。

当前生产导入存在以下链路：

```text
core / option → meta → clustermeta → cluster
                    ↘ cluster
```

`meta` 的两个入口分别是 [replicated_engine.go](../fs/meta/replicated_engine.go) 和
[scope.go](../fs/meta/scope.go)。因此本地导出也传递引入共识、HTTP/WebSocket 包。
这是编译依赖；本次没有测量由此导致的启动或吞吐成本。

## 第一步：移出具体元数据复制适配器

建议新增真正实现 `meta.Engine` 的公开 `fs/metareplica`，形成以下依赖：

```text
core / option → meta
metareplica → meta + clustermeta
cmd / clusterbackup → metareplica
```

`ReplicatedEngine` 对具体 Authority 的注册、屏障和提交适配放入新包。
确定 edits 的编码、原子应用及 native marker 是元数据原语，应留在 `meta`：
[namespace_transfer.go](../fs/meta/namespace_transfer.go) 也直接使用这些结构，不能整文件搬走。
跨包后由 `meta` 提供有界的 edits 构建/应用接口，错误也由本层定义，再由适配器转换，
避免原语通过 `clustermeta.ErrSequence` 再次引入上层依赖。
同时整理 `scope.go` 使用的 NamespaceID/name 纯规则，消除第二条 `meta → cluster` 依赖。
具体归属需兼顾存储与身份语义，不把业务校验塞进 `utils`，也不让 codec 反向依赖 fs。

迁移必须保持 edits 与 marker 同事务、Apply 后持久化、全局序号允许跨域/abort 跳号，
快照复用已有 Authority 屏障。适配器拥有 base，Authority 仍由组装方关闭。
只将具体类型改为仍含 `clustermeta` 类型的接口，不能切断 Go 导入关系。

完成标准：`go list -deps` 中 `fs/core`、`fs/option` 和本地导出不再传递引入
`clustermeta`、`cluster`；现有复制、空间隔离、完整/单空间恢复和 native 重建回归通过。

## 第二步：分离命令配置和服务生命周期

[MetaServer](../cmd/cluster_meta_raft.go) 仍持有私有 `*serverCommand`，运行时会修改命令的
storage 配置；导出一个类型名尚不足以供其他程序独立构造服务。

先在现有代码中引入明确的运行配置，由 CLI/TOML 一次转换，运行期只修改服务自己的状态。
Meta 的完整运行实现可随后迁入公开 `service/meta`；新目录必须拥有实际实现。
Auth 已有独立值配置，优先将其运行实现迁回现有 `fs/clusterauth`，以 `Runtime` 区分已有
HTTP `Server`。`cmd` 保留参数、配置加载及启动组装，不为每种服务再建一层转发包装。
Data/Gateway 可沿用同一原则，按实际职责逐步处理，无需同时搬迁。

空间、账号、资源预算和引用根四部分共享锁序、maintenance gate 和关闭顺序，
应作为 Meta runtime 的一个完整生命周期单元处理，避免拆成四个互相回调的小包。

另一个可独立迁移的边界是 [backupProtectionManager](../cmd/cluster_backup_protection.go)：
约 500 行持久保护生命周期已通过 Engine、维护锁和回调接入，适合迁入现有
`fs/clusterbackup`。CLI 只保留参数转换和 RPC；跨空间记录、活动上传和维护锁继续由
同一个 owner 管理，未知发布结果保守保留，不能因拆包提前释放对象保护。

旧 paired 运行分支也应独立清理。当前 Raft 仍复用
[cluster_ha.go](../cmd/cluster_ha.go) 中的 placement 注册/节点转换，以及
[cluster_auth_ha.go](../cmd/cluster_auth_ha.go) 中的 Auth 绑定，不能按文件名整批删除。
先提取共用绑定，再移除旧模式路由和专属参数；用于协调备份的稳定应用日志继续保留。

完成标准：服务配置不依赖命令类型，启动不反写 CLI 状态，能直接构造 Meta/Auth；
既有启动、失主、取消/关闭、在线空间管理、备份和重建回归保持通过。
Auth 必须完成 typed seed 与 quorum 门禁后才进入 Ready；关闭仍先排空 RPC，
再停止 Raft Apply，最后关闭 Auth DB，避免后台任务使用已释放数据库。

## 第三步：提取通用加权 Raft 核心

四个 `weighted_raft_*.go` 生产文件共 1,518 行，只通过 opaque command、Apply 和 Call
回调与业务连接，现已迁入公开 `utils/raft`，拥有协议、WAL 和生命周期。
`clustermeta` 保留应用 seq/hash/domain、Authority 门禁与 native 水位适配，Auth 继续复用。

此次拆分已处理两处边界：核心拥有自己的错误，Authority 在边界转换；
[weighted_genesis.go](../fs/clustermeta/weighted_genesis.go) 通过受约束、有界的 `raft.InitializeFromCommands` 导入 opaque 命令，不再访问 Raft 私有状态，不能为迁包公开数据库和 hard-state。

Raft index 与应用 seq 各有职责，不能合并。Authority 的 snapshot/restore 文件保存应用日志，
并非 Raft snapshot；完整 WAL 重放和备份恢复仍依赖它们。
完成标准是配置哈希、wire、WAL 字节及确认边界不变，核心测试迁入所属包，
业务层的 genesis、恢复及 Authority 集成测试继续通过。

## 暂不需要改动的部分

- FUSE、NBD、Afero 共用 `core.Access`，远程 `clusterfs.Client` 也实现同一接口，继续保留。
- `codec/cluster` 是远程压缩，`codec/worker` 是独立算法进程；保持 codec 不依赖 fs。
- Gateway 服务发现用于寻址，Meta Registry 用于容量和 placement 决策，两者职责分别保留。
- `clusterbackup` 跨库协调一致捕获，跨多个存储包的依赖符合其职责。
- 三类缓存保持当前无环依赖；父包 `utils` 继续只依赖标准库，独立 `utils/raft` 使用 bbolt/XXH3。
- `clusterstore` 的 placement/RF3 名称可后续细化；先处理边界，暂不为命名迁移公开导入路径。
- 生产 `meta/pebble.go` 与实验 `meta/pebble/` 明确区分，后者尚未接入三种导出。

## 本次已完成

`65a7953` 删除命令层重复的 Data 授权对象转换、receipt 编码、响应证明和签名 header 定义，
直接复用 `fs/clusterdata` 的公开规范；身份与 Issuer 策略继续由组装层提供。
没有改变传输格式或确认边界。受影响包及全量纯 Go 测试、vet、构建均通过。

同步修正目录树、当前依赖图与过时的“双副本/无自动选主”注释。
后续独立步骤已将共识核心及白盒测试迁入 `utils/raft`，业务调用方直接使用新路径；复制适配器与命令服务拆分仍待完成，没有据此宣称性能提升。
