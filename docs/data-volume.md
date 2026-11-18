# DataVolume 与分布式去重

当前实现使用稳定的逻辑 `DataVolumeID` 定位数据，把物理节点变动与文件引用分开。去重仍按命名空间内的内容进行；卷 ID、节点、文件路径和压缩算法都不进入去重键。

## 身份和读取

| 身份 | 含义 |
| --- | --- |
| NamespaceID | 用户数据和授权隔离边界 |
| 文件系统 VolumeID | 挂载握手核对的卷身份 |
| DataVolumeID | 一组不可变对象的稳定逻辑定位，32位十六进制 |
| NodeID + storage incarnation | 物理副本服务及其本次存储身份 |
| ObjectID | 由命名空间和精确编码描述生成的不可变实体身份 |

普通 chunk/CDC 叶子引用保存 raw hash、原文长度、实际 codec、编码长度，以及 `DataVolumeID`、`EncodedHash`。本地 backend 的最后两个字段为空；分布式对象两者同时存在。CDC 父引用保存完整窗口身份与内联有序 manifest，定位字段只在叶子，不分配实体。

```mermaid
flowchart LR
    F[文件 inode 中的叶子 Ref] --> V[内存 DataVolume 路由表]
    V --> R[三个 NodeID 与 storage incarnation]
    R --> M[注册租约解析健康地址]
    M --> S[Meta 批量签发精确 STS]
    S --> D[HTTP 读取与完整性校验]
    H[namespace + rawhash 内容索引] --> W[写入去重]
    W --> F
```

Meta 从已批准的文件引用重建精确 descriptor，只对卷表做 O(1) 内存查询，不逐内容查询 bbolt，也不下载数据来识别 codec。每次计划复用一次成员快照，批量签发后保留本 region 副本优先顺序。region 为空仍可启动。

这里的 O(1) 是逻辑定位成本。当前客户端仍向 Meta 申请读取计划和短期 STS；尚未增加客户端数据卷路由缓存或离线读授权。数据解码、长度、编码 hash 和原文 hash 校验保持原有边界。

## 先去重，再编码和分配

1. 客户端取得单 inode 版本租约，按卷格式形成 fixed/CDC 叶子并计算 raw hash。
2. 每页最多256项查询 `(NamespaceID, RawHash)`，同时核对 RawSize。命中返回完整 canonical 引用，跳过压缩和 Data 上传。
3. miss 才编码；没有压缩收益时保留 raw。Meta 选择逻辑卷，签发三个精确上传计划。
4. 三个不同 Data 都持久提交，回执签名及完整 descriptor 核对成功，才发布 canonical 内容记录。
5. 客户端使用服务端返回的完整 canonical 引用提交 inode 版本。竞争者即使编码不同，也必须采用已发布的 codec、卷 ID 和编码 hash。

同命名空间的跨文件、客户端及不同候选卷共享内容索引。同内容并发首次上传的 pending 计划共享同一个卷/RF3，不因卷 rollover 分散到额外副本组；各计划的 upload/attempt 仍独立。不同编码的并发 miss 可能各自计算和上传，最终只发布一个 canonical 表示，失败/竞争遗留实体按保护和 GC 规则处理。

不同命名空间不物理去重，ObjectID 和 STS 都绑定空间。普通 core 压缩上传通过 `chunk.RepresentationPutter` 保留原文身份，通过 `ReferenceResolver` 取回完整 canonical 引用；FUSE、Afero、blk 共享 core/files 链路，无需各自实现去重策略。

Write 的确认仍是 RF3 持久对象加 Meta 提交；eventual Home 模式只改变元数据复制确认边界。批量查询、内存路由或代理入口都不把成功确认降为单份 Data。

## 容量与横向扩展

每个命名空间默认有64个分配槽，内容 hash 选择槽；槽中活动卷容量用尽或对象数达到上限后创建新卷。新卷按健康、容量、权重、draining 和 region 选择 RF3 组，增加 Data 节点后的新卷可分布到新节点；已有卷由 rebalance 迁移。

```toml
[meta.data_volume]
bytes = "32MiB"
objects = 64
slots = 64
```

```bash
cpfs server meta -c meta.toml --cluster-config credentials/meta.json \
  --listen 127.0.0.1:7430 --metadata /data1/cpfs-meta/metadata.db \
  --data-volume-bytes 32MiB --data-volume-objects 64 --data-volume-slots 64
```

这些配置同样适用于 `server promote`；完整初始化和其他必需材料见[部署指导](weighted-deployment.md)。CLI 的 bytes 范围8MiB..1TiB、objects 为1..10000、slots 为1..4096；SDK 的 bytes 还必须不小于其 MaxObjectBytes。纯配置调整不重写旧卷。维护预算至少覆盖一个配置中的完整卷，时间预算仍可能使慢网络上的迁移失败并等待重试。

卷表当前常驻RAM并设有数量上限：SDK为 `max(MaxListEntries, DataVolumeSlots)`，默认100,000个卷，所有命名空间共用预算。空卷保留定位，暂不自动回收；大量滚卷或长期写删可能触发 `ErrListLimit`，需要规划上限，不能声称无限横向扩展。

卷只管理逻辑位置，Data 上仍是原来的逐对象 backend 键，没有引入大 segment 打包。这一步减少位置重复和读定位开销，不代表已消除小对象存储成本，也没有修改本地 RAID0 backend。

## 整卷迁移和恢复

repair/rebalance 先验证完整对象集，将卷封闭并提高 epoch，拒绝旧 pending 发布；随后复制和核验该卷全部对象，最后用一次 CAS 更新 RF3 路由。中途任何对象失败都保留旧路由。文件引用的 DataVolumeID 保持不变，下一次计划自动解析新副本组；预算不能容纳整卷时明确报错。

路由 mutation 与内容索引沿同一 placement 提交器持久化，成功 Sync 后发布 RAM 表；重启从持久卷表重建。协调快照在同一事务内读取对象及卷，检查 namespace、外键、RF3、对象数和编码字节计数。完整/单命名空间备份携带所需卷表；单空间恢复只替换选中空间，保留其他租户当前数据。操作入口见[协调备份](distributed-runtime.md#协调备份与离线恢复)。

显式 eventual 的 namespace outbox/snapshot 当前不自动复制 placement 卷表，复制专用副本也不会自动提升为文件服务。恢复完整服务仍需协调备份/相应 placement 状态，不能把 namespace 已追平解释为整个 Meta 已可切换。

GC 当前按完整 descriptor 保守保护活对象的所有物理实体，以保留旧读取计划和备份可达性。因此迁移、失败上传或编码竞争后的残留不会立即收缩回严格三份。默认 Raft runtime 的在线物理 GC 仍关闭；更细粒度回收需要持久退休路由和读取保护机制，尚未实现。新上传 RF3 与备份根完整性不受此限制影响。

## 格式和验证范围

本次全量检查和真实多进程 FUSE 结果见[2026-11-18 验证记录](data-volume-validation-20261118.md)，包含实际物理字节、服务重启、入口路由就绪条件和保留的失败尝试。

本次格式同时更新：metadata schema8、history `CPFSHV07`、复制 batch6、files 协议13/14、codec registry3、CDC `compactfs-cdc-v2`/`CFSCDC02`、placement `compactfs-clusterstore-v2`。文件系统布局标记仍为v2，Data descriptor/HTTP对象键不变。旧格式明确拒绝，没有隐式迁移；现有挂载没有因源码变更自动更新。

真实 `net/http` + WebSocket 回归位于 [files/volume_dedup_test.go](../fs/cluster/files/volume_dedup_test.go)：fixed/CDC、跨 codec、跨客户端、首次并发竞争、删除共享文件，并实际枚举 RF3 payload 核对长度和 hash。每文件208,896字节的确定数据集，gzip/fixed 最终4个唯一对象、12个物理 payload 共13,053字节；gzip/CDC 为7个唯一对象、21个 payload 共13,755字节。第二个相同文件不再编码、不发客户端 Data 请求，物理字节不增加；删除其中一个名字后另一文件仍可读。

这些数字是功能数据集的 payload 字节，不含元数据库、inventory、目录或分配块开销，也不是吞吐基准。另有 RAM 路由不增加 bbolt 事务、pending/过期/签票失败、整卷迁移中断/重试、重启、三元数据引擎、history/CDC/复制及协调备份恢复回归。普通与 race 测试不代替跨物理机带宽、FUSE 吞吐或断电验证。
