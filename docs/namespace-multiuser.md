# 可选多用户与命名空间隔离

多用户隔离已实现。一个用户对应一个命名空间，每个空间可以有多组 AK/SK；AK 是账号，SK 是 HMAC 签名密钥。挂载直接读取私有凭据文件，不需要交互输入密码。完整服务部署见[网关与 Auth](gateway-auth.md)，主备与灾备见[运行说明](distributed-runtime.md)。

## 模式和默认用户

| 设置或名称 | 当前行为 |
| --- | --- |
| 默认初始化 | 单一默认空间，继续要求 AK/SK 认证 |
| `server init --multi-user` | 开启多用户模式，初始只有默认空间 |
| `server init --namespaces team-a,team-b` | 自动开启多用户，额外创建两个独立空间 |
| 空名称 `""`、`root` | 同一个默认空间，NamespaceID 为空，保留已有单卷布局 |
| `--namespace-keys 2` | 每个空间生成两组读写 AK/SK 和两组只读 AK/SK |

`root` 是空间别名，没有跨用户权限，也不等同于 Linux root。账号管理、集群备份和维护使用独立的 `admin` 控制身份。空名称不允许空 AK/SK 或匿名挂载。

集群内 AK 唯一，一个 AK 只绑定一个空间。空间名称与随机生成的固定 NamespaceID 分开保存，名称不参与磁盘路径。Meta 按认证结果选择空间，客户端发送路径、inode 或伪造 namespace 字段都不能切换用户。一个空间当前对应一个卷；各卷的格式、VolumeID、文件树、历史、配额和缓存状态独立。

## 初始化和挂载

在新的目录初始化凭据；命令拒绝覆盖已有文件：

```bash
cpfs server init --directory secrets \
  --meta-server http://10.0.0.11:7410 \
  --standby-server http://10.0.0.12:7410 \
  --namespaces team-a,team-b --namespace-keys 2
```

生成的 `meta-a.json`、`meta-b.json`、`meta.json` 和 `auth.json` 含同一空间目录及身份绑定。服务启动方式保持[部署指南](gateway-auth.md)中的命令，将对应 JSON 分发给各服务。每个客户端仅分发自己的凭据文件，保持文件权限 0600。

| 文件 | 归属与权限 |
| --- | --- |
| `client.json`、`client-2.json` | 默认空间，两组读写凭据 |
| `reader.json`、`reader-2.json` | 默认空间，两组只读凭据 |
| `client-team-a-1.json`、`client-team-a-2.json` | team-a，两组读写凭据，共享同一文件树 |
| `reader-team-a-1.json`、`reader-team-a-2.json` | team-a，两组只读凭据 |
| `client-team-b-1.json` 等 | team-b，独立文件树 |

```bash
cpfs mount -gw gw-a:7420 --foreground \
  --cluster-credentials secrets/client-team-a-1.json \
  --data-route direct /mnt/team-a

cpfs mount -gw gw-b:7420 --foreground \
  --cluster-credentials secrets/client-team-a-2.json \
  --data-route proxy /mnt/team-a-second

cpfs mount -gw gw-a:7420 --foreground \
  --cluster-credentials secrets/client-team-b-1.json /mnt/team-b
```

前两个挂载互见文件。第三个挂载即使使用相同路径和 inode 数字，也访问另一个卷。`--server` 仍可覆盖网关入口；远程配置对 FUSE、Afero 和 blk 共用。没有新增 `--ak`、`--ask-sk` 或交互式密码参数。

SDK 使用 `option.WithRemote(option.RemoteConfig{CredentialsFile: "client-team-a-1.json", Server: "http://gw-a:7420"})`，交给 `clusterfs.Open`。凭据中的 NamespaceID 会与已签名的卷响应核对；直接使用 AK/SK 调用 SDK 时，同时设置 `RemoteConfig.NamespaceID` 或 `clusterfs.ClientConfig.NamespaceID`。这个字段用于核对预期归属，不能选择另一个空间。

## 运行架构与一致性

```mermaid
flowchart LR
    K1["team-a: AK-1 / SK-1"] --> G["Gateway 集群"]
    K2["team-a: AK-2 / SK-2"] --> G
    K3["team-b: AK-3 / SK-3"] --> G
    G --> M["Meta: 按认证 NamespaceID 路由"]
    M -->|"查身份 / 精确 STS"| A["独立 Auth: DB事务 / 内存身份快照"]
    A <-->|"可选 auth 域同步 WAL"| A2["Auth 备用"]
    M --> R1["team-a core: 根目录 / 句柄 / 历史 / 配额"]
    M --> R2["team-b core: 根目录 / 句柄 / 历史 / 配额"]
    R1 --> DB["同一 metadata DB: 独立 bucket 前缀"]
    R2 --> DB
    R1 --> P["同一 placement DB: 独立 key 前缀"]
    R2 --> P
    DB --> W["共享 namespace / placement 双域 WAL"]
    P --> W
    W --> S["同步 Meta 备机"]
    R1 -.-> D["共享 RF3 Data: 对象 ID 绑定空间"]
    R2 -.-> D
    R1 -.-> C["共享 CPU / FPGA Compress"]
    R2 -.-> C
```

每个空间有独立 `core.Access` 和文件服务状态，句柄、会话、写租约、计划、inode 索引不会跨空间复用。底层 metadata 与 placement 各共用一个物理数据库；`meta.Scope` 给 bucket 加前缀，`clusterstore.Scope` 给 placement key 加前缀。默认空间保留原布局。Scope 只借用数据库，关闭一个空间不关闭其他空间使用的底层资源。

所有空间继续通过现有 `namespace`、`placement` 两个域进入同一个同步主备 WAL，不增加按用户划分的复制权威。备机回放不依赖用户已挂载。空间目录也在 metadata 事务中持久化；外置 Auth 模式从持久账号目录获取空间，首次访问新空间时在线创建独立 core，并通过原有 WAL 持久化其目录与格式。内置 Auth 兼容模式仍使用静态配置。遗漏或改变已持久空间时拒绝将其归到默认用户。主备确认、结果不确定时停止准入、外部 fencing 和 Data gate 的边界保持一致。

默认空间沿用配置中的 cache 路径；其他空间使用相邻的 `CACHE.namespaces/NamespaceID`，raw owner 同样独立。外置 Auth 的 `CacheBytes`、`ReadCacheBytes`、`QuotaBytes`、`Workers`、`Weight` 和 `MaxInflight` 是持久空间策略。Meta 先扣除显式缓存预留，再按权重分配全局剩余磁盘/读缓存；raw 缓存按全局 writeback 预算与磁盘份额分配，启用时每个空间至少容纳一个 chunk。控制请求共用64个许可，后台 chunk 共用进程 worker 许可，同时受每空间并发限制，避免各空间分别放大总并发。

禁用或尚未打开的空间也计入缓存预留和权重。预算超总量或资源调整失败时，不宣称已完成运行时变更；管理员可用 `--wait` 等待 Meta 对账。raw 缩容保留所有 pin，允许暂时 used 超过新容量并反压新增写入，直到已确认数据排空；不会为兑现新预算丢弃脏数据。配额限制逻辑文件容量，不代表集群物理容量。Go 堆、元数据索引和协议状态仍有额外开销，缓存预算不是进程 RSS 上限。最多64个空间、8192个AK记录（含墓碑），初始化每类每空间最多16组凭据；空间禁用保留数据，不自动卸载或回收其 core。

## 认证与对象授权

控制连接继续使用 WebSocket HMAC-SHA256，签名覆盖握手随机 ConnID、集群/服务身份、序号及完整控制负载。Meta 从 Auth 查询 AK 对应的 NamespaceID 和权限；客户端从签名响应验证最终卷归属，成功后才发布挂载。XXH3-128 继续负责 bulk 校验，服务之间保持可信内网明文传输，公网 TLS 仍交给 Nginx。

文件计划的 STS 包含空间、卷、目标节点、操作、对象和期限。用户票据还绑定原始 AK 和持久 credential revision；Data/Compute 的本地撤销 gate 能拒绝旧 revision 或已禁用 AK。Meta 向 Auth 签票时传原始 AK，Auth 再次核对其空间、角色和有效期；不能用通用 `client` 主体混淆多个用户。后台存储任务使用明确的 Meta 服务身份与目标空间。内置 Auth 的兼容部署使用同一授权检查。

Data 对象 descriptor 和 ObjectID 绑定 NamespaceID；签收回执和压缩 Job proof 也覆盖空间。Data、代理和 Compute 同时比较票据与请求中的空间，签名正确但空间不同仍拒绝。去重只发生在同一空间，相同字节在不同空间得到不同对象 ID。Data 不查询 Auth 热路径，继续本地校验短期 STS。

非默认空间采用 v2 descriptor、卷响应和压缩 Job，带用户AK/revision的STS采用v3；旧版本不能忽略空间或撤销字段后继续执行。默认空间的 v1 对象 ID 和格式保持兼容。Data/Compress 注册声明 `namespace:v2` 能力，多用户 Meta 拒绝缺少该能力的节点。启用模式时应统一升级 Meta、Auth、Data、Compress 和客户端。

## 在线账号、AK 和撤销

独立 Auth 使用 bbolt 类型化 namespace、credential、revocation 表。JSON 只在全新数据库首次 bootstrap，或旧的仅代数库迁移时导入；重启不会用旧 JSON 覆盖数据库，也不会复活已删除的 AK。账号写入持久事务成功后才发布不可变内存快照；Lookup/Issue 查内存，控制连接的每次请求也重新校验当前身份。Auth HA 可将同一事务通过独立的 auth 域同步复制，见[部署说明](gateway-auth.md#auth-主备)。

管理员可在线创建空间、修改展示名或资源策略、禁用空间，以及创建、列表、禁用、删除或轮换 AK。禁用空间保留其文件和身份审计；重新启用不会复活单独撤销的 AK。展示名修改保留不可变ID，Meta通过持久catalog对账更新名称，原客户端ID归属不变；空间停用不等于永久删除存储。一个空间可有多组 AK/SK，`Principal` 只是账号展示标识，授权始终定位具体 AK 与不可变空间ID。

```bash
cpfs auth namespace create -gw gw-a:7420 --cluster-config secrets/admin.json \
  --name team-c --quota-bytes 107374182400 --weight 2
cpfs auth key create -gw gw-a:7420 --cluster-config secrets/admin.json \
  --namespace team-c --principal alice --out secrets/alice.json
cpfs auth key create -gw gw-a:7420 --cluster-config secrets/admin.json \
  --namespace team-c --principal auditor --reader --out secrets/auditor.json
cpfs auth namespace update -gw gw-a:7420 --cluster-config secrets/admin.json \
  --namespace team-c --quota-bytes 214748364800 --max-inflight 8 --wait
cpfs auth key disable -gw gw-a:7420 --cluster-config secrets/admin.json \
  --ak OLD_ACCESS_KEY --wait
```

`key list` 不返回 SK；create/rotate 只把新 SK 写入 `--out` 的0600新配置，拒绝覆盖。新的私有配置可直接用于挂载。Auth 提交禁用、删除或轮换后立即拒绝旧 AK 的身份查询和新票；已有 STS 还要同步到 Meta/Data/Compute 的持久撤销门禁。`--wait` 等待 Meta 排空在途用户操作并收到全部配置 Data 及在线 Compute 的持久 ACK，成功后才确认整个节点集合的撤销边界。节点不可达时返回“Auth已提交、ACK未齐”，不会回滚身份变更；后台也持续传播撤销。服务重新注册前先完成该门禁同步。

管理 AK 轮换先创建并安全保存新配置，再禁用旧 AK；轮换当前管理员的 `--wait` 自动使用新配置。Meta/Data/Compute 等服务 AK 按角色运维，不能用普通用户配置替换。内置 Auth 兼容模式没有这一套动态账号数据库，应使用独立 Auth 部署。

## 备份与恢复

管理员 `server backup create` 排空全部空间的活动句柄和后台写入，在同一个 authority 屏障下捕获 metadata、placement、authority 三镜像。多用户 manifest v2 记录完整名称/NamespaceID/VolumeID/格式清单，遗漏空间或跨空间对象会失败。Data 实体不包含在镜像内，须继续保留。

`server namespace-backup create/list/restore` 提供单空间备份。v3 manifest 只导出选定空间的逻辑 metadata 和 placement。恢复必须停止当前 Meta/导出，以当前完整三库为基底写新目录，只替换目标空间，再向保留的统一 WAL 前缀追加确定恢复记录；其他空间保持当前内容，fresh standby 能重放完整结果。恢复校验当前与备份对象、持久副本身份和有界 mutation 批次；失败不发布半成品。仍需更高 epoch、新 incarnation、旧主 fencing、替换同步 standby 和 Data gate ACK。

```bash
cpfs server namespace-backup create -gw gw-a:7420 \
  --cluster-config secrets/admin.json --namespace team-a \
  --backend /data1/cpfs-independent-backups
cpfs server namespace-backup list --namespace team-a \
  --backend /data1/cpfs-independent-backups
```

备份捕获前先持久登记对象保护根；发布与保留清理完成后，`server backup reconcile` 对账已绑定的 manifest，确认删除的旧备份才释放保护。旧外部备份先用 `server backup protect` 导入根再启用GC。单空间恢复取当前与选定备份保护根并集，防止回滚顺带丢失较新备份的保护；无法确定的发布状态继续保留。操作步骤见[协调备份](distributed-runtime.md#协调备份与离线恢复)。

独立 Auth 必须另外执行 `auth backup create/restore`。Auth 灾备恢复要求全新目标、更高签票 epoch 和新 incarnation，并永久退休备份中全部 client/reader 用户AK、擦除所存SK；只能创建全新AK，不能轮换或重新启用旧AK。这样备份之后才发生的用户撤销也不会被旧备份复活。空间、配额与身份审计保留。admin/服务身份为恢复控制面而保留，其备份之后的撤销须用最新可信配置或撤销日志对账，并轮换管理密钥。

严格Auth恢复将native applied marker归0并保留来源序号审计；HA两副本用同一备份、同一新signing generation恢复为一致seed，必须使用全新Auth WAL目录，旧Auth全部fence。协调Meta/Data签票代数门禁后才能激活。不能只升epoch便声称旧长期AK已安全撤销。完整命令见[Auth恢复材料](gateway-auth.md#备份与恢复材料)。

普通单卷 backup/rebuild/migrate 不直接处理多空间数据库；POSIX ACL、hardlink 和完整 unlink-open 仍不是当前支持范围。没有交互密码、匿名挂载或把 `root` 变成跨空间超级用户的功能。

真实进程/FUSE复现入口为 `scripts/verify-gateway-cluster.py --namespaces`，它验证同空间多AK共享、跨空间同路径隔离、reader拒写、错误SK和重启持久性；[历史验证记录](namespace-validation-20261109.md)保留对应版本结果，不能据此替代新增管理/恢复功能的当前测试。新增操作的跨机证据见[维护验证](cluster-maintenance-validation-20261109.md)。
