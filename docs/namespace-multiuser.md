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

`root` 是空间别名，没有跨用户权限，也不等同于 Linux root。集群备份使用独立的 `admin` 服务身份。空名称不允许空 AK/SK 或匿名挂载。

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
    M -->|"查身份 / 精确 STS"| A["独立 Auth: AK 归属与权限"]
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

所有空间继续通过现有 `namespace`、`placement` 两个域进入同一个同步主备 WAL，不增加按用户划分的复制权威。备机回放不依赖用户已挂载。空间目录也在 metadata 事务中持久化；配置遗漏或改变已持久空间时，Meta 拒绝启动，不能把数据悄悄归到默认用户。主备确认、结果不确定时停止准入、外部 fencing 和 Data gate 的边界保持一致。

默认空间沿用配置中的 cache 路径；其他空间使用相邻的 `CACHE.namespaces/NamespaceID`，raw owner 同样独立。当前每个空间各有配置指定的缓存、队列、worker 和读缓存预算，总资源消耗随空间数量增加；不是全局共享的内存配额。初始化最多 64 个空间（含默认）、每类最多 16 组凭据，不提供自动 runtime 回收。

## 认证与对象授权

控制连接继续使用 WebSocket HMAC-SHA256，签名覆盖握手随机 ConnID、集群/服务身份、序号及完整控制负载。Meta 从 Auth 查询 AK 对应的 NamespaceID 和权限；客户端从签名响应验证最终卷归属，成功后才发布挂载。XXH3-128 继续负责 bulk 校验，服务之间保持可信内网明文传输，公网 TLS 仍交给 Nginx。

文件计划的 STS 包含空间、卷、目标节点、操作、对象和期限。Meta 向 Auth 签票时传原始 AK，Auth 再次核对其空间、角色和有效期；不能用通用 `client` 主体混淆多个用户。后台存储任务使用明确的 Meta 服务身份与目标空间。内置 Auth 的兼容部署使用同一授权检查。

Data 对象 descriptor 和 ObjectID 绑定 NamespaceID；签收回执和压缩 Job proof 也覆盖空间。Data、代理和 Compute 同时比较票据与请求中的空间，签名正确但空间不同仍拒绝。去重只发生在同一空间，相同字节在不同空间得到不同对象 ID。Data 不查询 Auth 热路径，继续本地校验短期 STS。

非默认空间采用 v2 descriptor、token、卷响应和压缩 Job，旧版本不能忽略空间后继续执行。默认空间的 v1 对象 ID 和格式保持兼容。Data/Compress 注册声明 `namespace:v2` 能力，多用户 Meta 拒绝缺少该能力的节点。启用模式时应统一升级 Meta、Auth、Data、Compress 和客户端。

## 备份、恢复和当前范围

管理员 `server backup create` 排空全部空间的活动句柄和后台写入，再在同一个 authority 屏障下捕获 metadata、placement、authority 三镜像。多用户 manifest 为 v2，记录完整名称/NamespaceID/VolumeID/格式清单；校验每个空间的 staged/history 状态及其自身 placement 引用，遗漏空间或跨空间对象会失败。

离线恢复仍写全新目录，逐对象验证完整内容，建立新 incarnation 和更高 epoch；恢复配置带回清单，所有 Data gate ACK 后才重新服务。备份不包含独立 Auth 的身份 JSON、代数状态库或 Data 实体，需另外保留。普通单卷 backup/rebuild/migrate 不支持直接处理多空间数据库，避免遗漏其他空间的依赖。

当前凭据由初始化生成，Auth 从私有 JSON 加载，状态库持久化认证代数。尚未提供在线用户创建/删除、AK 管理 API、单用户导出/恢复、单 AK 即时撤销或独立 Auth 自动选主。修改身份后需要重启相应服务；已有 STS 在原期限内仍有效，不能把删一条 JSON 身份描述成即时撤权。已有卷开启多用户需保留默认身份/空间及原持久状态，不能重新运行 init 来覆盖原集群凭据。

验证包括真实 HTTP 的跨空间 inode/句柄/会话/计划/STS 拒绝、同空间多 AK、reader 拒写、错误 SK/预期空间拒绝，以及双 Meta 丢库后全空间协调备份恢复。真实进程/FUSE 的复现入口为 `scripts/verify-gateway-cluster.py --namespaces`；具体结果以本次[验证记录](namespace-validation-20261109.md)为准。
