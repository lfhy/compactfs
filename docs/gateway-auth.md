# 独立 Auth 与对等网关

当前部署由独立 Meta/Auth 加权 Raft 组、对等 Gateway、RF3 Data 和可选 Compute 组成。完整初始化、成员配置和启动示例集中在[加权 Raft 部署](weighted-deployment.md)；本页说明入口、配置、发现及认证。普通换主由各组存活加权多数自动完成，Gateway 不参与投票。

Auth 保存账号、NamespaceID、多组 AK/SK、revision 和撤销记录，管理事务经 Auth 共识持久后发布内存快照。Meta 负责文件版本、写租约、placement 及节点注册表，并向 Auth 查询身份、申请批准范围的 STS。客户端不直接向 Auth 申请任意 grant。Gateway 不需要客户端 SK、角色 JSON 或 STS 签票密钥。

挂载从私有凭据文件读取 AK/SK 并完成 HMAC 握手，不要求交互密码。读写和只读身份分别使用 client/reader 凭据；空名称与 `root` 是默认空间。隔离空间和多个 AK 的配置见[多用户与命名空间](namespace-multiuser.md)。

## 当前运行结构

```mermaid
flowchart LR
    C[客户端] --> G1[Gateway A]
    G1 <-->|发现与带 HMAC 的流式转发| G2[Gateway B]
    G1 --> M[本区 Meta 成员]
    G2 --> M2[另一区 Meta 成员]
    M <-->|经固定网关服务路径的 Raft RPC| M2
    G1 --> A[独立 Auth Raft 成员]
    G2 --> A2[独立 Auth Raft 成员]
    A <-->|独立账号状态机复制| A2
    G1 --> D[本区 Data / Compute]
    G2 --> D2[另一区 Data / Compute]
```

服务只向 owner Gateway 注册可达的私网地址。跨网关流量先转 owner，只有 owner 连接服务；gossip 不要求另一网关能直拨该私网地址。Meta/Auth 用物理副本 ID 与实时角色、generation/term 注册。默认 `/v1/control`、`/v1/auth/control` 只选明确 leader；`/v1/services/{kind}/{physicalID}` 可固定到 follower 的复制接口，原有端到端身份验证与 quorum 门禁继续生效。

网关保留已观察最高 generation/term，较高 term 的 follower 也能压住旧主路由，租约到期不会让路由回退。与新 term 隔离的网关仍可能连接旧地址，服务必须自己以 quorum 屏障拒绝新业务请求。服务租约只由服务续期，gossip 不延长其过期时间。

## 全局入口与配置层次

`-gw` / `--gw` 可在命令前后使用，裸 `host:port` 等价于 `http://host:port`，默认 `http://127.0.0.1:7420`。这是连接入口，与网关自己的监听地址分开。默认配置属于运行进程用户的 HOME；换机器、用户或 sudo 启动时应核对路径。

覆盖顺序为：内置默认值 → `~/.compactfs/config.toml` → 服务公共文件 → 端口实例文件 → 显式 `-c FILE` → CLI。网关公共文件是 `gateway.toml`，7420 实例是 `gateway-7420.toml`；Auth、Meta、Data、Compress 对应 `auth`、`meta`、`data`、`compress` 前缀。缺失的默认文件忽略，显式文件缺失报错。

先用全局、公共、显式配置和 CLI 的 port 选择实例文件；`--listen IP:PORT` 本身不选择实例，需要时同时传 `--port`。实例内的 port 必须与选中值一致。表递归合并，数组整体覆盖，所以实例 peers 替换公共 peers。空配置文件不清除低层字段；显式 `-c ''` 禁用文件配置层。

```toml
# ~/.compactfs/config.toml
[cluster]
gw = 'http://127.0.0.1:7420'
mesh_key = '相同的私有网关共享密钥'
```

```toml
# ~/.compactfs/gateway.toml
[gateway]
host = '127.0.0.1'
region = 'a'
```

```toml
# ~/.compactfs/gateway-7420.toml
[gateway]
port = 7420
advertise = 'https://gw-a.example'
peers = ['https://gw-b.example']
```

每台网关使用自己的 advertise。region 可省略，默认空字符串；网关和服务均未配置区域也能正常启动、发现和读写，不要求不同区域才能组成 RF3。示例中的 `region = 'a'` 和 `--region` 可直接删除；已有配置可用 `--region=` 清空。gw/auth 用 `--host` 与 `--port` 监听，server meta/data/compress 用 `--listen`。Nginx 与网关同机时可只监听回环，advertise 填其他区域实际可达的 HTTPS 域名。私网服务向同机网关注册回环地址是有效部署，不应把 `0.0.0.0` 当作服务地址公布。

## 启动与加入网关

```bash
# A：Nginx 将外部域名转发到此回环端口。
cpfs gw --host 127.0.0.1 --port 7420 \
  --advertise https://gw-a.example --region a
# B：在另一台机器独立运行。
cpfs gw --host 127.0.0.1 --port 7420 \
  --advertise https://gw-b.example --region b
# 任一可达管理终端：A/B 对等组网，没有父子 upstream。
cpfs gw join -gw https://gw-a.example https://gw-b.example
```

`gw join` 与后续成员同步将 peers 原子保存到网关进程用户的 `gateway-PORT.toml`，保留其他配置，以 0600 写入。启动时读取 peers 重连，服务租约重新注册；StatePath API 还可保存已观察的权威代数，CLI 的 peers 配置只保存成员。

管理、注册和内部转发使用相同的 `[cluster].mesh_key` / `--mesh-key` 时，所有网关、join 命令和注册服务须一致。网关间应用转发的 HMAC 绑定方法、路径、查询、目标、时间和有界 hop history，不读取 bulk body；mesh 凭据进入后端服务前被删除。控制 RPC 与 Data/Compute 的 HMAC/STS 保持端到端校验。

每个 Meta/Auth 成员、Data 和 Compute 使用本区域网关作为 `-gw`。Data/Compute 在注册连接失败或被旧主拒绝后，尝试配置中的 MetaServer、MetaServers 和网关，只重试幂等 register/heartbeat。它们从网关学习实际 advertise 与 region，将固定服务路径加入 PublicEndpoints；不把本地 `localhost -gw` 种子直接发布给其他主机。

Gateway `/healthz` 只表示网关进程可接收请求。固定服务路径下的 Meta/Auth `/healthz` 只在当前 quorum leader 实际就绪时返回 200，follower 为 503；`/replicaz` 查看共识和应用状态。Data/Compute health 表示注册租约有效。应先启动节点，再等待 Meta 文件服务就绪，最后用真实读写验证链路。

<a id="auth-主备"></a>

## Auth 高可用

Auth 使用独立 Raft 组，不与 Meta 共用投票成员或 term。首次初始化用 `--auth-raft-members` 指定物理成员，每个成员分发自己的身份、一次性投票文件，使用独占 DB 和 authority 目录。默认单成员没有节点容错，完整命令见[Auth Raft](weighted-auth.md)。

follower 拒绝账号查询、签票和管理变更，仅开放已认证复制接口。普通选举只改变共识 term，不修改 STS 的 AuthEpoch/incarnation。严格灾备需推进签票代数、永久退休旧用户 AK，并为新组保留一致恢复 seed；不能用旧初始化 JSON 覆盖已经持久化的身份表。故障与重建说明见[自动恢复](auth-ha.md)。

## 客户端与公网入口

```bash
mkdir -p ~/mnt/cpfs
cpfs mount -gw https://gw-a.example --foreground \
  --cluster-credentials ~/.compactfs/cluster/client.json \
  --data-route proxy ~/mnt/cpfs
```

客户端只取得自己的角色凭据；AK 标识身份，SK 用于 HMAC。CLI `--server` 优先于 `-gw`，CLI `-gw` 优先于文件中的远程地址。显式网关且未指定凭据时，使用 `~/.compactfs/cluster/client.json`；没有远程配置时仍可挂载本地卷。SDK 与 blk 使用相同边界，见[SDK 和块导出](distributed-runtime.md#sdk-和块导出)。

proxy 经接入网关 `/nodes/{nodeID}` 到 owner，再到私网服务。direct 使用 Meta 批准的节点入口，内外入口仅竞速同一节点，写入探测后只上传一次。跨公网部署只需公开网关入口，不要求 Data/Meta/Auth/Compute 各自有公网端口。

Nginx 负责证书和 TLS，程序内保留 HTTP/WS。下面示例保持路径与查询，转发 Upgrade，并关闭数据流缓冲；证书路径换成部署管理的实际材料：

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    '' close;
}
server {
    listen 443 ssl;
    server_name gw-a.example;
    ssl_certificate /etc/nginx/certs/gw-a.crt;
    ssl_certificate_key /etc/nginx/certs/gw-a.key;
    client_max_body_size 64m;
    large_client_header_buffers 4 64k;
    location / {
        proxy_pass http://127.0.0.1:7420;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_request_buffering off;
        proxy_buffering off;
        proxy_read_timeout 300s;
        proxy_send_timeout 300s;
    }
}
```

body、header 和超时上限应与实际 chunk/票据规模匹配。客户端只对白名单查询重新认证和连接，修改结果未知时不重放，旧句柄可能返回 `ESTALE`。

每个服务当前向一个配置的 owner 网关续租；owner 不可达时，其他网关不会拿私网地址越过它直连。需要恢复 owner，或将服务接入存活网关，并保证原有固定成员 URL 仍由可用入口承接。稳定域名或负载均衡入口可指向可用网关；单纯增加 gossip 成员不能消除 owner 故障域，也不能补足 Meta/Auth 的投票多数。

## 备份与恢复材料

[协调备份](distributed-runtime.md#协调备份与离线恢复)保存 namespace、placement、authority 三镜像与引用根；[单空间备份](namespace-multiuser.md#备份与恢复)只回退选定 scope，保留其他空间当前状态。两者都依赖保留下来的 Data 实体，不包含独立 Auth DB。角色凭据、最新 Auth 状态、各机配置和 Data storage identity/gate 应另行保管。

当前 Raft 模式尚未开放跨 leader 的在线物理 GC，不能通过开启配置或手动调用绕过；备份 protect/reconcile 仍可管理对象保护生命周期，命令见[运行维护](distributed-operations.md)。

Auth 的离线 backup/restore、新签票代数与用户 AK 退休步骤见[Auth Raft](weighted-auth.md)。Meta 全组灾备使用完整应用 journal 和 `server raft-init --journal` 生成匹配的新共识 genesis；完整备份及单空间恢复链路已通过真实 HTTP 的正常及 race 回归，完整步骤和隔离要求见[Meta Raft 灾备恢复](weighted-meta-recovery.md)。

当前默认 Raft 的真实两物理机结果见[跨机验证](weighted-crosshost-validation-20261109.md)。2026-11-09 早期[网关报告](gateway-auth-validation-20261109.md)保留当时的版本、主备与 FUSE 测试条件，不作为当前默认部署步骤或吞吐承诺。
