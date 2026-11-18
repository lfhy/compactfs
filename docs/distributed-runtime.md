# 分布式运行与确认边界

当前部署使用独立的 Meta、Auth 加权 Raft 组、对等 Gateway、RF3 Data 和可选 Compute。`cpfs server init` 默认创建各自的单成员组；单成员便于启动，不提供节点容错。多机成员、身份分发及完整启动命令见[加权 Raft 部署](weighted-deployment.md)，网关配置和 Nginx 入口见[网关与认证](gateway-auth.md)。

显式 `server meta --meta-consistency eventual` 可选择 Home 本地持久提交、后台复制的模式，
配置、架构图和当前恢复限制见[最终一致模式](distributed-consistency.md#显式启用-meta-异步复制)。
以下 quorum、自动换主与协调备份说明描述默认 strict 部署。

Meta 保存 namespace、inode 版本、写租约与 placement，Auth 保存账号、稳定 NamespaceID、AK/revision 和撤销记录。Data 保存不可变编码对象，Compute 只负责计算。地址来自注册租约，文件引用携带稳定 DataVolumeID，卷表保存 RF3 位置，绑定 NodeID 和 storage incarnation；更换磁盘必须产生新的 incarnation。网关发现不参与投票，也不保存文件元数据或 STS 签票密钥。

可选命名空间由 `--namespaces team-a,team-b --namespace-keys 2` 初始化。不同空间使用独立文件树、对象与授权，多个空间共用 Meta 的 namespace/placement 两个应用域及同一共识日志；空名称和 `root` 都表示默认空间。详见[多用户与命名空间](namespace-multiuser.md)。

## 一致性、切主与重连

Meta/Auth 各组的选举、提交和线性化读都要求严格超过本组总票权的一半。票权决定 quorum，priority 影响选举等待时间，Data 权重决定对象放置；三者分别配置。新主必须通过当前 term 的 quorum 屏障并应用已提交前缀，Meta 至少取得三个可用 Data 的注册和持久门禁确认后才开放文件服务。少数派不能发新计划、签新票、续节点租约或提交文件版本。

主节点故障后由存活多数自动选举。正常重启保留 native DB、应用 journal 和 Raft 状态；丢盘成员先进入恢复态，从其他成员取得 quorum 证明并追齐完整提交前缀后恢复投票。完整日志可重建 native 数据库。丢失权重多数或所有可信日志时需要灾备材料，不能重跑初始化生成一个空组便宣称原卷已恢复。

网关默认入口只路由明确的 leader，按共识 generation/term 收敛。物理服务路径可以到达 follower 的复制接口，文件与账号请求仍受服务自身 quorum 门禁约束。客户端只对白名单查询重建连接、重新认证，并核对 NamespaceID、VolumeID 与卷格式；结果未知的修改不自动重放。旧会话的文件句柄返回 `ESTALE`，应用应重新打开；失败不能丢弃尚未提交的脏数据。

## 直连、代理与确认边界

`--data-route direct` 为默认值。客户端先批量查询命名空间内的内容索引，命中复用完整 canonical 引用；miss 才编码并分配逻辑卷。Meta 发放精确对象范围的短期 STS，客户端向三个不同 Data 上传，核对持久签名回执，再提交位置索引和 inode 版本。每 inode 同时只有一个写租约，过期票据或版本冲突不能发布引用。Write 返回已确认 RF3 对象和 Meta 多数权重提交，不降级成单份对象确认；失败上传可能留下尚未引用的对象。

`--data-route proxy` 经接入网关 `/nodes/{nodeID}` 转发相同请求，确认边界不变。跨区域流量先到服务 owner Gateway，再到私网 Data；Data 无需开放公网端口。Data 自动公布 owner Gateway 的固定服务路径，也可显式使用 `--public-domain` 添加入口。同一节点的读可以竞速内外入口，首个合法响应胜出并取消另一个，完整校验后才交付；写入先进行签名 HEAD 探测，再只向一个入口上传，错误不触发 body 重放。

控制 RPC、票据与请求描述使用 HMAC-SHA256，bulk 的原文和编码表示使用 XXH3-128，不额外对整份数据计算 SHA-256。服务内使用明文 HTTP/WS；需要保密的外部链路由网关前的 Nginx 终止 TLS，部署见[网关入口](gateway-auth.md#客户端与公网入口)。

Data 请求默认有两分钟处理期限，可用 `--request-timeout` 或 `[data].request_timeout` 调整，覆盖准入、锁等待、上传/下载、持久提交、签名回执和响应 Flush。Meta 文件 stream 受票据和计划较早期限限制。Data/Compute 的权威与撤销门禁保持到完整响应 Flush；取消会打断阻塞 I/O，并在清除连接期限前等待取消回调退出。

停止 Data/Compute 时先拒绝新请求、取消已有请求并停止注册，再等待最多十秒连接优雅关闭；超时关闭连接后，仍须等待全部已进入 handler 退出，才释放 inventory、worker、设备与状态锁。十秒不表示可以提前释放活跃资源。

DataVolume 的路由、去重键、配置、整卷迁移及版本边界见[逻辑数据卷](data-volume.md)。O(1) 指已批准 chunk 引用到内存卷表的定位；读取仍需 Meta 计划与精确 STS。

## 压缩服务与调度

`cpfs server compress --codec gzip/lz4/zstd/minlz` 提供 CPU 压缩服务；`--codec fpga-gzip` 等 producer 可复用 `--worker-mode auto|external` 和设备 worker。节点向 Meta 登记算法、编码速率、并发与队列。读取始终按 chunk 保存的 wire codec 解码；远端结果不更小时存 raw，未知 codec、签名错误、长度不符或损坏结果不能发布。远程失败或超时可回退同格式的本地 CPU。

调度估计包含 RTT、编码时间、队列和双向数据传输成本。Meta 的 `--compute-network-mibps`、`--compute-local-mibps`、`--compute-rtt`、`--compute-ratio` 与节点 `--encode-mibps` 可配置；默认值是估计，不是已测网络带宽。`--compute-force-remote` 用于验证远程路径，不跳过授权与完整性检查。

## 副本维护与 GC

Meta 默认每十秒执行有界 repair/rebalance，`--maintenance-interval 0` 关闭后台维护。修复完整验证源对象，复制到目标并验证持久签名回执，全部对象成功后再在同一共识日志中以 CAS 一次发布该 DataVolume 的新 RF3 位置。Data 的 `--weight` 覆盖容量权重，`--draining` 避开新放置并由 rebalance 迁出；迁移先封卷并提高 epoch 以拒绝旧上传计划；旧实体不会因位置变更立即删除。要在一个 Data 故障后恢复 RF3，需要健康备用节点与足够容量。

当前 Raft 模式尚未接入跨 leader 的物理删除 fencing，启动时拒绝开启 `--maintenance-gc`；也不能把手动 GC 当成可用的绕行入口。repair/rebalance、备份保护登记与对账仍可使用，命令见[运行维护](distributed-operations.md#修复与迁移)。

## SDK 和块导出

```go
import (
    "github.com/lfhy/compactfs/fs/cluster/files"
    "github.com/lfhy/compactfs/fs/option"
    aferoexport "github.com/lfhy/compactfs/export/afero"
)

storage, err := files.Open(ctx, option.Config{},
    option.WithRemote(option.RemoteConfig{
        Server: "https://gw-a.example",
        CredentialsFile: "credentials/client.json",
        DataRoute: "proxy",
    }))
// 检查 err；停止所有适配器后 storage.Close()。
view, err := aferoexport.New(storage)
```

同一个 `core.Access` 供 FUSE、Afero 和 blk 使用。CLI 使用 `--server`、`--cluster-credentials`、`--data-route`，TOML 为 `storage.remote.server/credentials/data_route`，blk 对应 `block.storage.remote`。只读身份使用 `reader.json`；块导出还应指定 `--read-only`。块内普通文件系统仍需单个客户端协调，不能把共享块设备当作集群文件系统。

远程客户端不打开本地 namespace 或 raw 缓存；本地 CPU codec 可用于直连编码及远程压缩回退。公开选项见[存储选项](../fs/option/README.md)。

## 协调备份与离线恢复

完整备份由 admin RPC 发起，排空所有空间的已确认写入，登记持久对象保护根，并在共同 authority barrier 内捕获 namespace、placement、authority 三镜像。屏障释放后上传到独立 Local/S3 backend，最后发布 manifest。单空间备份包含选定 scope 的逻辑数据与位置，恢复时必须以当前完整集群状态为基底，保留其他空间和较新的备份保护。

```bash
cpfs server backup create -gw http://127.0.0.1:7420 \
  --cluster-config credentials/admin.json --backend /data1/cpfs-backups --retention 7
cpfs server backup list --backend /data1/cpfs-backups
cpfs server namespace-backup create -gw http://127.0.0.1:7420 \
  --cluster-config credentials/admin.json --namespace team-a --backend /data1/cpfs-backups
```

协调镜像不复制全部 Data 实体，也不包含独立 Auth DB。另行保管角色身份、最新 Auth 状态、Data 对象和 storage identity/gate 文件；普通单卷元数据备份不能替代三镜像协调备份。

全组灾备与单节点自动追赶不同。灾备必须停止并隔离旧组，校验备份及对象，保存恢复后的完整应用 journal，通过 `server raft-init --journal` 为新共识 generation 生成匹配的 genesis，再从空 native 库重放；不能将空 Raft 组直接连接旧 native 数据库。完整备份与单空间恢复均已覆盖真实 HTTP 的正常及 race 回归；操作步骤见[Meta Raft 灾备恢复](weighted-meta-recovery.md)，账号退休与独立身份库恢复见[Auth Raft](weighted-auth.md)。

## 当前范围与验证

服务端支持同命名空间的非目录硬链接，多个名字共享 inode、属性和数据；Link/Unlink/RenameEntry/RenameEntryFlags 经过 writer 与 direct lease 门禁；原子 Exchange 保留两侧 inode，任一侧活动 direct lease 都返回 EAGAIN。
尚未提供逐 inode POSIX ACL。删除或替换打开目标的最后链接后，既有远端文件句柄继续读写和 Stat；目录引用绑定会话，关闭/过期时释放，core 在最后 owner 与任务结束后回收持久 orphan。活动 direct lease 仍阻止拓扑变更。
文件控制仍有共享锁，RF3 与持久提交会影响小块写入成本；不能用本地缓存或单节点的吞吐样本代替多数派确认路径。

当前的三节点真实 HTTP 测试与两物理机验证见[加权 Raft 部署](weighted-deployment.md#验证)、[跨机回归](weighted-crosshost-validation-20261109.md)。2026-11-09 早期主备、固定 upstream 和 FUSE 结果保留在[历史 v1 报告](distributed-v1-validation-20261109.md)，它们不是当前默认 Raft 部署的操作说明。
