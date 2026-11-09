# 分布式运行与部署

v1 包含独立 Auth、对等 Gateway、Meta 主备、RF3 Data 和可选压缩服务。现行三机部署、配置分发与启动步骤见[Auth 与网关部署](gateway-auth.md)。本页说明共同的持久性与恢复协议，并保留内置 Auth 的兼容部署示例：身份认证、签票和 Data/Compute Registry 放在 Meta 内，旧 `server gateway --upstream` 只转发 WebSocket 控制 RPC 与同端口 HTTP stream。独立模式由 Auth 管身份和签票、Gateway 发现服务，Meta 仍保留 Data/Compute Registry 和版本、租约权威；两种网关均不保存签票密钥或元数据。Meta 不需要暴露公网；公网 TLS 证书由 Nginx 等入口代理管理，服务本身使用明文。

Meta 管理 namespace、对象位置和写租约，Data 保存不可变编码对象；位置记录只保存稳定 NodeID/storage incarnation，连接地址从注册租约解析。每个对象通过 rendezvous 放到三个不同的健康 Data，容量和流量可由更多 Data 分担。压缩节点只计算，结果仍经过 RF3 上传与 Meta 提交。

挂载按私有凭据中的 AK/SK 做 HMAC 认证，读写/只读权限限于所属空间。空名称和 `root` 是默认空间，没有跨用户权限；用户与宿主 Linux UID/GID 分开管理。

可选多用户已支持：初始化增加 `--namespaces team-a,team-b --namespace-keys 2`，每个挂载读取所属空间的凭据文件。不同空间隔离文件树、对象和授权，共用现有两域主备 WAL；协调备份 v2 覆盖全部空间，见[多用户部署与架构](namespace-multiuser.md)。

## 最小主备拓扑

以下命令使用 `cpfs`（安装时指向 `compactfs` 的符号链接），各前台服务在独立终端运行。仅对新测试目录操作：

```mermaid
flowchart LR
    C[客户端] --> G[兼容 Gateway 固定 upstream]
    G --> M[Meta 主：内置 Auth / Registry]
    M <-->|同步 WAL| S[Meta 备用]
    C -->|direct 数据| D[RF3 Data]
    M -->|proxy forward| D
    M --> K[可选 Compress]
```

这是同机回环验证拓扑；真实多机应按[现行部署指南](gateway-auth.md)配置具体地址。Meta 命令明确关闭外置 Auth，避免已有 `[cluster].gw` 配置自动切换模式；空的 `storage.toml` 不会清除服务配置低层字段。

```bash
mkdir /data1/cpfs-cluster-demo
cd /data1/cpfs-cluster-demo
printf '' > storage.toml
cpfs server init --directory credentials --data-nodes 3 --compute-nodes 1 \
  --meta-server http://127.0.0.1:7420 --standby-server http://127.0.0.1:7415

cpfs server gateway --listen 127.0.0.1:7420 --upstream http://127.0.0.1:7410
cpfs server meta -c storage.toml --cluster-config credentials/meta-b.json \
  --external-auth=false --listen 127.0.0.1:7415 --peer http://127.0.0.1:7410 \
  --metadata meta-b/namespace.db \
  --cluster-index meta-b/placement.db --authority-directory meta-b/authority \
  --cache '' --writeback=false --metadata-backup=false \
  --codec gzip --worker-mode local --chunk-size 1MiB --sync-mode backend
cpfs server meta -c storage.toml --cluster-config credentials/meta-a.json \
  --external-auth=false --listen 127.0.0.1:7410 --peer http://127.0.0.1:7415 \
  --metadata meta-a/namespace.db \
  --cluster-index meta-a/placement.db --authority-directory meta-a/authority \
  --cache '' --writeback=false --metadata-backup=false \
  --codec gzip --worker-mode local --chunk-size 1MiB --sync-mode backend

cpfs server data --cluster-config credentials/data-1.json --listen 127.0.0.1:7411 --directory data-1
cpfs server data --cluster-config credentials/data-2.json --listen 127.0.0.1:7412 --directory data-2
cpfs server data --cluster-config credentials/data-3.json --listen 127.0.0.1:7413 --directory data-3
cpfs server compress --cluster-config credentials/compute-1.json \
  --listen 127.0.0.1:7414 --directory compute-1 --codec gzip --worker-mode local

mkdir mount-a mount-b
cpfs mount -c storage.toml --foreground --server http://127.0.0.1:7420 \
  --cluster-credentials credentials/client.json --data-route direct mount-a
cpfs mount -c storage.toml --foreground --server http://127.0.0.1:7420 \
  --cluster-credentials credentials/client.json --data-route proxy mount-b
```

主 Meta 先开放注册接口，收到全部配置 Data（至少三个）的有效注册后，恢复与备用的相同日志前缀，更新所有配置 Data 的持久认证门禁，然后激活卷。备用只提供复制接口，`/healthz` 保持 503，`/replicaz` 可检查复制状态。生成的 `meta.json` 仍供单 Meta 开发验证使用，只有 `meta-a.json`/`meta-b.json` 具有同步主备配置；单 Meta 不提供主节点容错。

多机部署时使用各机器可达的 `--listen` 和 `--advertise http://内网IP:端口`。各 Data 与压缩节点通过 `--meta-server` 或角色文件中的稳定 Gateway/DNS 入口注册、续租并公布能力。地址只保存在租约里；磁盘更换会产生新 storage incarnation，不能继承旧盘的副本身份。

角色 JSON 以 0600 创建并拒绝覆盖，只初始化一次再按角色分发。client/reader 只持自身 AK/SK，Data/compute 只持自己的身份和用途密钥；本节兼容模式的 Meta 持有身份集合并本地签票，固定 upstream Gateway 不另建 Auth 或 Registry。`reader.json` 只读，`admin.json` 才能申请在线备份。各机器的默认配置和凭据路径取决于运行用户的 HOME，默认回环网关不会自动寻找远端节点。

## 直连、公网入口与确认边界

`--data-route direct` 为默认值。Meta 发放精确对象范围的短期 STS，客户端直接向三个 Data 上传，验证三个持久签名回执后提交位置索引和 inode 版本。每 inode 同时只有一个写租约，版本冲突和过期票据不能发布引用；失败上传留下不可见 orphan。该路径的每个 Write 返回都已完成 RF3 与元数据持久确认，跨客户端立即可见。

`--data-route proxy` 使用接入的 Meta/Gateway `/nodes/{nodeID}` 转发相同对象请求，确认边界相同。Data 可配置 `--public-domain https://example.com/nodes/data-1` 公布第二入口。读请求竞速同一节点的两个入口，选首个合法响应并取消另一个；完整 XXH3 校验后才交付。双入口写入先做有签名、无数据 body 的 HEAD 探测，将可达入口缓存一分钟，再向选定入口上传一次；上传错误使缓存失效，修改请求不会自动重放。

旧协议客户端仍可使用 Meta 文件 stream：Write 表示 Meta 接受数据，local fsync 仅确认 Meta 本机 raw 可恢复，backend fsync 才排空到 RF3。不要把旧 stream 与直连的 Write 确认边界混为一谈。原始数据和编码表示都使用 XXH3-128；HMAC-SHA256 只覆盖小型控制消息、票据和描述，不对整份 bulk 再做 SHA-256。XXH3 不提供认证或保密。

Nginx 需转发 WebSocket Upgrade 和流式 body，并配置适合 chunk 的请求大小及超时。Meta 默认提供 Data 和 compute 的内部 forward，Gateway upstream 指向当前主 Meta；公网证书只部署到入口代理。

## 主备一致性和手动切换

namespace 与 placement 使用同一个全局 authority WAL。PREPARE 两侧持久化，再持久 COMMIT 决定，两侧应用同一 hash/序号后才确认客户端。网络错误、取消或 ACK 丢失导致结果不确定时，主节点关闭读写，必须恢复核对前缀；不会退化成单份 Meta 确认。各域的最后应用序号可因其他域或 abort 跳号，全局日志仍严格有序。

v1 使用显式外部 fencing 和人工切换，没有自动选主。停止旧客户端和备用服务后，提升备用的命令示例：

```bash
cpfs server promote -c storage.toml --cluster-config credentials/meta-b.json \
  --metadata meta-b/namespace.db --cluster-index meta-b/placement.db \
  --authority-directory meta-b/authority \
  --replacement-config credentials/meta-a.json --replacement-directory replacement-a \
  --promoted-server http://127.0.0.1:7415 --peer http://127.0.0.1:7410 \
  --fence-command '["/path/to/fence-host","meta-a"]'
```

fencer 必须实际隔离旧主，命令退出成功才允许持久提升；传入 shell 字符串或自行声明“已隔离”不构成 fencing。新主使用更高 epoch 和新 incarnation。`replacement-a` 必须是全新目录，含同一提升记录绑定的 `meta.json`/`promotion.json`；以该配置启动替换 standby，并显式指定 `replacement-a/namespace.db`、`replacement-a/placement.db`、`replacement-a/authority`。空库通过 WAL 完整重放，不覆盖旧主库。提升在配置发布期间中断可用同参数重试收尾，不重复 fencing 或换 epoch。

新主会等待替换同步 standby，重新更新所有 Data 的持久 gate 并验证 ACK，然后才服务。压缩节点注册和 epoch 变化时也先更新 gate，旧 STS 会被拒绝；压缩服务不可用时回退 CPU。兼容固定 upstream 部署将 Gateway upstream 或稳定 DNS 切至新主，并重新挂载/连接客户端；现有会话不自动迁移。独立 Auth 模式还必须保留原 Auth 状态，以提升配置的新 epoch/incarnation 重启 Auth；对等网关按服务重新注册收敛，操作见[外置 Auth 切换](gateway-auth.md#权威故障与切换)。备份恢复同样需要旧主隔离。

## 压缩服务与调度

`server compress --codec gzip/lz4/zstd/minlz` 提供独立 CPU 服务；`--codec fpga-gzip` 等 producer 可接现有 `--worker-mode auto|external` 和加速卡 worker。读取按 chunk 的实际 wire codec 解码。远端结果不更小时存 raw；未知 codec、错误签名、损坏结果和解码长度不符会被拒绝，远程失败/超时回退相同格式的本地 CPU。

调度估计包含编码速率、并发/队列、RTT、原文和编码结果的双向网络成本；默认值是可配置估计，不代表已知网络。Meta 的 `--compute-network-mibps`、`--compute-local-mibps`、`--compute-rtt`、`--compute-ratio` 控制调度，节点 `--encode-mibps` 登记算力。`--compute-force-remote` 便于验证实际远程路径，不跳过授权与校验。并发、排队、请求大小及超时均有界。

## SDK 和块导出

```go
storage, err := clusterfs.Open(ctx, option.Config{},
    option.WithRemote(option.RemoteConfig{
        Server: "http://127.0.0.1:7420",
        CredentialsFile: "credentials/client.json",
        DataRoute: "direct",
    }))
// 检查 err；停止所有适配器后 storage.Close()。
view, err := aferoexport.New(storage)
```

相同 `core.Access` 可传给 FUSE、Afero、blk。`cpfs blk serve --server URL --cluster-credentials client.json --data-route proxy` 接入同一卷；块卷仍由一个客户端负责块内文件系统一致性，不能让普通 ext4 等变成集群文件系统。只读使用 `reader.json`，块导出同时指定 `--read-only`。

CLI/TOML 共用 `storage.remote.server/credentials/data_route`；blk 使用 `block.storage.remote`。客户端不创建本地 Namespace、raw cache 或 worker；本地 CPU codec 作为直连/远程压缩回退。普通 `core.New` 拒绝 Remote，避免误开本地卷。

## 协调备份与离线恢复

`server backup create` 是管理员控制 RPC。Meta 先阻止新的文件操作、同步全部活动句柄并排空已确认的 backend 写入，再在 namespace、placement 和 authority 共用的 gate 内捕获同一序号的三个镜像。屏障释放后才把镜像和不可变对象根列表上传到独立 backend，manifest 最后发布。备份目标不能是 Meta 正在使用的对象索引；命令支持独立 Local 目录或 S3。

```bash
cpfs server backup create --cluster-config credentials/admin.json \
  --server http://127.0.0.1:7420 --backend /data1/cpfs-independent-backups \
  --prefix cluster/backups --retention 7
cpfs server backup list --backend /data1/cpfs-independent-backups \
  --prefix cluster/backups
```

恢复必须停止旧 Meta 和其他写入者，确认旧主已被物理隔离，并为恢复卷提供至少三个 Data member。members 文件只保存连接和持久身份，不保存密钥：

```json
[
  {"node_id":"data-1","storage_incarnation":"disk-1","endpoints":["http://10.0.0.11:7411"]},
  {"node_id":"data-2","storage_incarnation":"disk-2","endpoints":["http://10.0.0.12:7411"]},
  {"node_id":"data-3","storage_incarnation":"disk-3","endpoints":["http://10.0.0.13:7411"]}
]
```

```bash
cpfs server backup restore --backend /data1/cpfs-independent-backups \
  --prefix cluster/backups --key MANIFEST_KEY \
  --cluster-config credentials/meta-a.json --members recover/data-members.json \
  --directory recover/volume --output-config recover/meta.json \
  --node-id meta-a --peer-node-id meta-b --role leader
```

restore 只写全新目录，不修改备份源。它校验三镜像、namespace/placement 的引用和同序号、三个 Data 的持久身份，并对每个对象至少读取一个完整副本来验证 descriptor、长度和 XXH3-128；随后写入新的 authority incarnation 和更高 epoch。`--output-config` 以 0600 且不覆盖方式生成与新 authority 一致的 Meta 配置。用恢复配置启动时应显式指向恢复目录：

```bash
cpfs server meta -c storage.toml --cluster-config recover/meta.json \
  --external-auth=false \
  --metadata recover/volume/namespace.db \
  --cluster-index recover/volume/placement.db \
  --authority-directory recover/volume/authority
```

恢复后的 authority 仍不 Ready；Meta 必须完成 Data gate 更新和持久 ACK、Recover 与 Activate 后才重新服务。恢复主从两份时要给两者指定同一个新 incarnation/epoch 和各自的原角色配置，并保持对端地址可达。备份不替代 fencing，也不能证明旧主已经隔离。

上面的恢复启动命令仍采用本页内置 Auth 兼容模式。独立模式改用外置 Auth 配置，并按[Auth 备份与恢复材料](gateway-auth.md#备份与恢复材料)同步其代数；协调 manifest 不包含外置 Auth 身份文件与状态数据库，需单独保管。

## 当前限制和验证

- 整卷只读/读写授权已实现；服务端逐 inode POSIX ACL、hardlink 和完整 unlink-open 语义尚未实现，打开目标的 unlink/替换返回 EBUSY。
- Meta 文件控制状态仍有全局锁；小块写入需要重建不可变窗口，持久同步与 RF3 会放大其成本。完整覆盖省去旧对象读取，raw 固定窗口直接上传请求拥有的字节，不减少持久确认。
- CLI chunk 上限 8 MiB；新卷格式仍版本化固定，旧卷不能靠改配置猜测格式。
- immutable orphan 的集群 GC、自动修复、容量权重调度、在线迁移尚未实现。RF3 最少三 Data，少一节点能读已有副本，新数据写入拒绝降级。
- 普通 namespace 单库备份不含 placement 和 authority；灾备使用协调 manifest，且保留 Data 实体和原 Meta 节点密钥。备份自身不复制全部 Data 内容。

真实 FUSE 及主备故障脚本：`scripts/verify-cluster.py`、`scripts/verify-cluster-ha.py`；备份端到端测试为 `TestPairedMetaOnlineBackupIndependentRestoreAndRestart`，压缩验证见 [codec/cluster](../codec/cluster/README.md)。本机回环、同物理磁盘的结果只验证多进程链路和确认边界，不代表跨机带宽或主机物理故障。后续实现与性能证据见[本轮报告](distributed-v1-validation-20261109.md)，初始拓扑记录保留在[历史报告](distributed-validation-20261109.md)。
