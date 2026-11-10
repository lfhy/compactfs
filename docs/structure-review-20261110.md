# 项目结构评审：2026-11-10

本次按三个真实依赖边界调整：通用加权Raft归`utils/raft`，具体元数据复制适配归
`fs/replica`，命令最初按职责分为`cmd/config`、`cmd/storage`和`cmd/cluster`。
随后公共配置实现整体迁至顶级[conf](../conf/AGENTS.md)，调用方直接导入新包；
下文第三步的规模和验证保留`f9e9575`时的快照，不作为后续迁移的测量结果。
存储、协议和共识实现继续留在原有公开业务包，不增加顶层service层或转发包。
当前导航见[目录地图](../codemap/directories.md)和[包依赖图](../codemap/architecture.md)。

## 评审起点

初始审查依据`65a7953`源码与生产导入关系，当时各目录直属非测试Go文件规模为：

| 范围 | 生产文件/行数 | 当时发现的职责耦合 |
| --- | --- | --- |
| `cmd` | 1 / 42 | CLI、共享存储配置与所有集群进程组装同包 |
| `fs/meta` | 19 / 6,567 | 本地事务包导入具体Authority和集群空间规则 |
| `fs/clustermeta` | 14 / 3,987 | 通用Raft、应用日志、门禁和恢复材料同包 |

计数包含注释、空行和平台变体，只用于说明职责集中度，不作为性能指标。

## 第一步：通用加权Raft

`dfaea37`将协议、持久WAL和生命周期实现迁入公开`utils/raft`；业务层直接使用
`raft.Config/Member/Request/Response`，不保留原核心API转发。
`fs/clustermeta`保留应用seq/hash/domain、Authority门禁与native水位适配，Auth继续复用。

核心拥有自己的错误，Authority在边界转换。[weighted_genesis.go](../fs/clustermeta/weighted_genesis.go)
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

## 保持的边界

- FUSE、NBD、Afero共用`core.Access`，远程`clusterfs.Client`实现同一接口。
- `codec/cluster`管理远程压缩，`codec/worker`管理独立算法进程；算法包不依赖fs。
- Gateway发现用于寻址，Meta Registry负责容量与placement，发现不代替领导授权。
- 协调备份仍由`clusterbackup`跨库捕获，统一quiesce、authority barrier与对象保护未改变。
- 父`utils`仅依赖标准库，独立`utils/raft`使用bbolt/XXH3。
- 生产`meta/pebble.go`与实验`meta/pebble/`保持明确区分。

`65a7953`此前已删除cmd重复的Data授权对象、receipt编码、响应证明与签名header，直接复用
`fs/clusterdata`公开规范，身份与Issuer策略仍由组装层提供。
本轮是职责和依赖整理，没有据此宣称吞吐或延迟提升；历史基准JSON保持原值。

本步已通过`CGO_ENABLED=0 GOWORK=off go test ./...`、`go vet ./...`与纯Go构建，
以及`CGO_ENABLED=1 GOWORK=off go test -race ./cmd/... ./utils`。
配置优先级、字面参数、早失败资源清理、原子发布和跨进程状态锁回归随职责迁入新包；
目录指南覆盖、实际生产依赖和Markdown本地链接也已核对。

提交后精确构建与真实两机故障回归见[结构调整验证](structure-validation-20261110.md)，
包括完整/仅authority丢盘重建、换主和RF3修复；原始失败尝试一并保留。
