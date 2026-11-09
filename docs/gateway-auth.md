# 独立 Auth 与对等网关集群

本指南描述当前已实现的独立 Auth、对等 Gateway、同步 Meta 主备和 RF3 Data 部署。`cpfs gw` 启动网关，`cpfs auth` 管理离线身份并签发 Meta 批准的 STS；Meta 继续管理文件版本、写租约和持久 placement。兼容的内置 Auth 部署及主备、备份协议见[分布式运行说明](distributed-runtime.md)。

当前挂载使用角色凭据文件中的 AK/SK 做 HMAC 认证，支持整卷读写或只读角色。可选用户、命名空间和同一用户的多组 AK/SK 见[多用户与命名空间设计](namespace-multiuser.md)，其中 namespace 隔离、`--namespace`、`--ak`、`--ask-sk` 均为规划，不能用于当前 CLI。设计中的空名称与 `root` 指向同一默认空间，不赋予跨 namespace 的超级权限；它们也不等同于运行进程的 Linux root 用户。

## 当前运行结构

```mermaid
flowchart LR
    C[客户端 FUSE / Afero / NBD] -->|HMAC 控制 RPC| G1[Gateway A]
    C -->|也可选择此入口| G2[Gateway B]
    G1 <-->|成员和服务租约| G2
    G2 <-->|成员和服务租约| G3[Gateway C]
    G3 <-->|成员和服务租约| G1
    G1 -->|转发客户端 RPC| M[Meta 主]
    G1 -->|转发 Meta 的 Auth RPC| A[独立 Auth]
    M -->|身份查询 / 批准的 grant 签票| G1
    M <-->|同步持久 WAL| S[Meta 备用]
    M -->|版本 / 租约 / placement| DB[(Meta 状态)]
    C -->|direct 数据 / STS 签名请求| D[三个不同主机的 Data]
    C -->|proxy 数据| G1
    G1 -->|按节点转发| D
    C -->|获授权的压缩任务| K[可选 Compress / 加速卡]
```

服务向接入网关注册地址和租约；Data/Compress 还向 Meta 注册持久身份及能力。网关交换成员和服务发现信息，没有父子关系，不参与 Meta 选主或 WAL 共识。客户端连接 Gateway/Meta，由 Meta 查询 Auth 并申请 STS；当前客户端不直接调用 Auth 登录或自行申请任意 grant。

服务本身使用明文 HTTP/WS。需要公网入口时由 Nginx 等代理终止 TLS，并转发 WebSocket Upgrade 和流式 body；Meta 和 Auth 保留在内网。HMAC 认证小型控制消息、凭据及请求描述，bulk 使用 XXH3-128 校验，明文内网不提供保密性。

## 三机拓扑与部署材料

以下示例使用三台可信内网主机；服务可以拆分到更多机器。每个前台服务在独立终端或进程管理器中运行。命令使用安装时指向 `compactfs` 的 `cpfs` 符号链接，假定运行用户能够写入指定的 `/data1/cpfs` 目录。

| 主机 | 服务与内网端口 | 本机角色凭据 |
| --- | --- | --- |
| A：`10.0.0.11` | Gateway `7420`、Auth `7430`、Meta 主 `7410`、Data `7411` | `auth.json`、`meta-a.json`、`data-1.json` |
| B：`10.0.0.12` | Gateway `7420`、Meta 备用 `7410`、Data `7411` | `meta-b.json`、`data-2.json` |
| C：`10.0.0.13` | Gateway `7420`、Data `7411`、可选 Compress `7414` | `data-3.json`、`compute-1.json` |

本例共置角色以减少机器数量。A 整机故障或被 fencing 时，同机 Auth、Gateway 和 Data-1 也会下线；仅提升 Meta 不能恢复 RF3 写入。必须恢复失去的 Data 故障域，并恢复或迁移 Auth 与网关入口；这不是单机故障后自动维持写入的拓扑。

三台网关必须能相互访问公布地址；接收注册的网关也必须能访问该服务地址。两台 Meta 的复制地址必须互通，Meta 必须能访问所有 Data/Compress 的内网地址及门禁接口。direct 客户端需要能访问 Data 公布的内网或 public 入口；否则使用 `--data-route proxy`。

只在引导机器的一个新目录执行一次初始化，然后按上表分发文件，不能在每台机器重新生成一个集群：

```bash
cpfs server init --directory /data1/cpfs-bootstrap/credentials \
  --data-nodes 3 --compute-nodes 1 \
  --meta-server http://10.0.0.11:7410 \
  --standby-server http://10.0.0.12:7410
```

在各目标主机的运行用户目录准备 `~/.compactfs/cluster`，仅放入该机器需要的角色文件，保持目录 `0700`、JSON `0600`。客户端只分发 `client.json` 或只读的 `reader.json`；`admin.json` 留给备份管理员。引导材料包含全部密钥，应单独保管。`meta.json` 是单 Meta 开发配置，本例使用 `meta-a.json` / `meta-b.json`。

Auth 的 `auth.json` 包含完整身份表和节点用途密钥。当前 Meta 的角色文件仍包含身份和节点密钥，外置认证时普通客户端/节点的身份查询及新票据签发必须经过 Auth，Meta 不在失败时本地回退。Meta 复制身份保留本地认证；Data/Compress 只持自身身份和用途密钥；Gateway 不需要角色 JSON 或 STS 签票密钥。

## 全局入口与配置层次

`-gw` / `--gw` 可在命令前后使用，裸 `host:port` 等价于 `http://host:port`，默认 `http://127.0.0.1:7420`。它是连接入口，不是网关监听地址。每台机器的 `~/.compactfs` 都属于该进程运行用户：换机器、换用户或通过 sudo 启动时，应重新核对配置与凭据路径；默认回环地址要求本机确有网关。

服务配置使用 `github.com/lfhy/flag` 的原生分层，覆盖顺序为：内置默认值 → `~/.compactfs/config.toml` → 服务公共文件 → 端口实例文件 → 显式 `-c FILE` → CLI。网关的公共文件为 `~/.compactfs/gateway.toml`，7420 端口的实例为 `~/.compactfs/gateway-7420.toml`；Auth 对应 `auth.toml` / `auth-7430.toml`，Meta/Data/Compress 对应 `meta` / `data` / `compress` 前缀。缺失的默认文件忽略，显式文件缺失时报错。

先用全局、公共、显式配置和 CLI 的 `port` 选择实例文件；`--listen IP:PORT` 本身不选择端口实例，需要时同时传 `-port`。实例内的 `port` 必须与选中端口一致。表递归合并，数组整体覆盖，实例 `peers` 替换公共 `peers`。空的 `-c FILE` 文件不会清除低层配置；明确指定 `-c ''` 才禁用配置文件层。以下启动命令假定各机已有配置与示例一致；复用旧 HOME 时先核对这些文件。

例如各服务所在机器可在自己的 `~/.compactfs/config.toml` 设置本机网关：

```toml
[cluster]
gw = 'http://127.0.0.1:7420'
```

A 上的公共 `~/.compactfs/gateway.toml`：

```toml
[gateway]
host = '0.0.0.0'
```

A 上的实例 `~/.compactfs/gateway-7420.toml`：

```toml
[gateway]
port = 7420
advertise = 'http://10.0.0.11:7420'
peers = ['http://10.0.0.12:7420', 'http://10.0.0.13:7420']
```

B/C 的 advertise 使用各自地址，不应直接复制 A 的实例文件。`gw/auth` 用 `--host` 与 `-port` 监听；`server meta/data/compress` 用 `--listen`，没有 `--host`。监听 `0.0.0.0` 时必须给出具体、可达的 `--advertise`；不要公布 `0.0.0.0` 或回环地址给其他机器。

`gw join` 和成员同步将 peers 原子保存到该网关进程运行用户的 `gateway-PORT.toml`，保留其他配置，不修改公共文件；文件以 `0600` 保存。启动时读取 peers 重连，服务租约由各服务重新注册。管理与注册 API 面向可信内网；需要管理共享密钥时，在所有网关、join 命令和注册服务上配置相同的 `[cluster].mesh_key` / `--mesh-key`。

公共 `meta.toml` / `data.toml` 等文件在对应服务表中设置 `credentials`、`listen`、`port`、`advertise`；卷参数继续使用 `[storage]` / `[compression]`。Auth 使用 `[auth].credentials`、`[auth].state`。状态目录必须位于各自机器的持久磁盘，每个进程独占自己的目录。

## 按顺序启动

先启动三台网关。A：

```bash
cpfs gw -port 7420 --host 0.0.0.0 --advertise http://10.0.0.11:7420
```

B：

```bash
cpfs gw -port 7420 --host 0.0.0.0 --advertise http://10.0.0.12:7420
```

C：

```bash
cpfs gw -port 7420 --host 0.0.0.0 --advertise http://10.0.0.13:7420
```

网关运行后，在可访问三机的管理终端执行 join：

```bash
cpfs gw join -gw 10.0.0.11:7420 10.0.0.12:7420
cpfs -gw 10.0.0.12:7420 gw join 10.0.0.13:7420
```

`join -gw A B` 表示 A/B 对等组建集群。本机回环验证时也必须先启动全部三个实例，再 join；这是独立于上面三机示例的端口用法：

```bash
cpfs gw -port 7420
cpfs gw -port 7421
cpfs gw -port 7422
cpfs gw join -gw localhost:7420 localhost:7421
cpfs -gw localhost:7421 gw join localhost:7422
```

然后在 A 启动 Auth，明确固定持久状态路径：

```bash
cpfs auth -port 7430 --host 0.0.0.0 \
  --advertise http://10.0.0.11:7430 -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/auth.json \
  --state /data1/cpfs/auth/authority.db
```

Auth 默认凭据路径为 `~/.compactfs/cluster/auth.json`；不指定 `--state` 时，状态位于凭据目录的 `auth-PORT.db`。更改监听端口或迁移机器时仍须保留原状态文件，不能借新路径重置认证代数。

在 B 启动 Meta 备用，再在 A 启动主节点。两者的存储格式参数保持一致，`--peer` 指向对端 Meta 的具体内网地址，不使用会路由到当前 leader 的网关地址。

B：

```bash
cpfs server meta -gw localhost:7420 --external-auth \
  --cluster-config ~/.compactfs/cluster/meta-b.json \
  --listen 0.0.0.0:7410 --advertise http://10.0.0.12:7410 \
  --peer http://10.0.0.11:7410 \
  --metadata /data1/cpfs/meta-b/namespace.db \
  --cluster-index /data1/cpfs/meta-b/placement.db \
  --authority-directory /data1/cpfs/meta-b/authority \
  --cache '' --writeback=false --metadata-backup=false \
  --codec gzip --worker-mode local --chunk-size 1MiB --sync-mode backend
```

A：

```bash
cpfs server meta -gw localhost:7420 --external-auth \
  --cluster-config ~/.compactfs/cluster/meta-a.json \
  --listen 0.0.0.0:7410 --advertise http://10.0.0.11:7410 \
  --peer http://10.0.0.12:7410 \
  --metadata /data1/cpfs/meta-a/namespace.db \
  --cluster-index /data1/cpfs/meta-a/placement.db \
  --authority-directory /data1/cpfs/meta-a/authority \
  --cache '' --writeback=false --metadata-backup=false \
  --codec gzip --worker-mode local --chunk-size 1MiB --sync-mode backend
```

新模式中显式 `-gw` 或配置 `[cluster].gw` 默认启用外置 Auth；示例仍明确写出 `--external-auth`。`--auth-server URL` 可覆盖 Auth/Gateway 入口，默认通过 `-gw` 访问 Auth。兼容模式使用 `--external-auth=false`。

Meta 开放 bootstrap 注册接口后，启动全部配置的 Data，不能先等待主 Meta `/healthz` 成功再启动 Data。分别在 A、B、C 执行：

```bash
# A
cpfs server data -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/data-1.json \
  --listen 0.0.0.0:7411 --advertise http://10.0.0.11:7411 \
  --directory /data1/cpfs/data-1
# B
cpfs server data -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/data-2.json \
  --listen 0.0.0.0:7411 --advertise http://10.0.0.12:7411 \
  --directory /data1/cpfs/data-2
# C
cpfs server data -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/data-3.json \
  --listen 0.0.0.0:7411 --advertise http://10.0.0.13:7411 \
  --directory /data1/cpfs/data-3
```

显式 `-gw` 同时选择节点注册入口；若另设 `--meta-server`，该参数优先于 `-gw`。本例初始化时写入角色文件的 `meta_server` 是主 Meta 地址；节点启动和客户端挂载时的 `-gw` 将访问改为网关入口。

C 可再启动压缩服务；它不参与 RF3 就绪条件，失败或不可用时按调度策略回退同格式 CPU：

```bash
cpfs server compress -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/compute-1.json \
  --listen 0.0.0.0:7414 --advertise http://10.0.0.13:7414 \
  --directory /data1/cpfs/compute-1 --codec gzip --worker-mode local
```

加速卡部署可改为对应 `fpga-*` producer 和 worker 参数，算力、带宽及队列估计见[压缩调度](distributed-runtime.md#压缩服务与调度)。切换 producer 不改变数据确认边界。

就绪检查应区分角色：Gateway `/healthz` 只表示网关进程存活，不代表 Auth/Meta 可用；Auth 当前只提供控制 RPC，没有 `/healthz`。Data/Compress 的 `/healthz` 表示 Meta 注册租约有效。Meta 主节点必须收到全部配置 Data 的注册、同步恢复主备 WAL 并取得 Data 持久 gate ACK 后才激活，其内网 `/healthz` 此时返回 200；备用 `/healthz` 保持 503，可查看 `/replicaz` 的复制状态。最后以真实挂载和读写验证整条链路。

## 客户端与公网入口

客户端只需自己的角色凭据，选择任一可用网关：

```bash
mkdir -p ~/mnt/cpfs
cpfs mount -gw 10.0.0.12:7420 --foreground \
  --cluster-credentials ~/.compactfs/cluster/client.json \
  --data-route direct ~/mnt/cpfs
```

AK 是身份标识，SK 用于 HMAC，不把 SK 当明文密码发给 Gateway。只读挂载换用 `reader.json`。`blk serve` 共用入口，FUSE/Afero/blk 的确认边界保持一致。显式网关且未指定凭据时，CLI 使用 `~/.compactfs/cluster/client.json`；没有显式网关且没有远程配置时仍挂载本地卷。CLI `--server` 优先于 `-gw`，CLI `-gw` 优先于文件中的远程地址。SDK 使用 `option.RemoteConfig.Server` 指定网关，见[SDK 示例](distributed-runtime.md#sdk-和块导出)。

网关可转发 `/nodes/{nodeID}` 数据请求；客户端不能访问 Data 时选 `--data-route proxy`。direct 模式可由 Data 的 `--public-domain https://example.com/nodes/data-1` 公布第二入口，并在入口代理配置实际转发。读取竞速同一节点的内外入口，写入只在探测后选择一个入口上传；请求不会因代理错误自动重放。Nginx 需支持 WebSocket Upgrade、禁用不必要的请求/响应缓冲，并设置适合 chunk 的大小与超时；证书由入口代理管理。

## 权威、故障与切换

Meta 通过统一 WAL 持久提交 namespace 和 placement，保留 inode 版本、写租约和门禁权威。网关按注册的 leader/epoch 路由，不替代 fencing、Recover/Activate 或 Data ACK。Auth 只为启动配置中精确的 epoch/incarnation 签票，RPC 调用方不能提升认证代数；新票据签发失败时不本地回退。Data 在本机验证 STS 范围、HMAC 和持久 gate。

主备切换按[手动提升步骤](distributed-runtime.md#主备一致性和手动切换)先停止客户端与备用进程，实际隔离旧主并 promote。命令会更新提升节点的原角色 JSON，生成替换 standby 的新配置和全新状态目录；跨机部署时将这些材料放到替换主机的独立目录，保留该配置指定的物理身份和新 epoch/incarnation，不能复用旧主数据库。`--peer`、`--promoted-server` 都应使用具体 Meta 地址。

外置 Auth 必须随切换或备份恢复同步更新：停止旧 Auth，将提升/恢复后 Meta 配置交给 Auth 运维端核对，然后保留原 Auth 身份文件和最新持久状态重启。以下命令假定 A 的其他角色仍允许运行，旧 Meta 已单独隔离；若 A 整机下线，应把原 Auth 身份和最新状态迁移到受控的存活主机或新机器，并相应更改 advertise、`-gw`：

```bash
cpfs auth -port 7430 --host 0.0.0.0 \
  --advertise http://10.0.0.11:7430 -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/auth.json \
  --state /data1/cpfs/auth/authority.db \
  --authority-config /path/to/promoted-meta.json
```

`--authority-config` 必须属于同一集群，它只采用新 epoch/incarnation，不替换 Auth 身份及节点密钥。提升配置中的地址或文件名不同不影响这项核对。持久状态拒绝旧 epoch 和同 epoch 不同 incarnation，不得删除状态绕过门禁。再启动新 standby 和新主，等待同步恢复与 Data ACK 后重新挂载客户端；已有会话不自动迁移。新网关依据重新注册的 leader/epoch 收敛，旧固定 upstream 部署则要切换 upstream 或 DNS。

网关集群当前有明确的可用性边界：每个服务只向配置的一个网关续租，该网关是注册 Owner；其他成员会先转发至 Owner，再到服务。Owner 下线时不能依靠其他成员已有地址继续直达服务，也没有自动更换注册入口。应恢复 Owner，或将受影响服务的 `-gw` 改到存活网关并重启，等待重新注册；客户端入口故障也需主动改连存活入口。持久 peers 不是服务租约、Meta 副本或 quorum，多网关不等于 Auth 自动高可用。

## 备份与恢复材料

[协调备份](distributed-runtime.md#协调备份与离线恢复)保存 namespace、placement、authority 同序号镜像和对象根，不包含外置 Auth 的 `auth.json`、认证状态数据库，也不复制全部 Data 内容。另行保管角色凭据、Auth 原状态、各机配置与 Data 持久实体；备份 Auth 数据库时先停止该 Auth，本版本没有独立 Auth 在线备份命令。不要只复制运行中的 bbolt 文件或删除 Data 的 storage identity/gate 文件。

恢复 Meta 后使用恢复配置的新 epoch/incarnation 重启 Auth，并保留恢复前可用的最新 Auth 状态；若该状态已记录更高 epoch，必须选择更高的恢复代数，不能回退。恢复仍要求隔离旧主、同步备用和 Data 实际 ACK。单独恢复旧 Auth 备份不能恢复集群，也不能证明旧签发者已被隔离。

回归证据见[验证报告](gateway-auth-validation-20261109.md)。入口 `scripts/verify-gateway-cluster.py` 覆盖三个实际网关、独立 Auth、Meta、RF3 Data 和双 FUSE，以及成员持久化、跨入口 direct/proxy、Auth 故障拒绝与重启、网关重启后的重新发现。现有回环测试不证明物理三机吞吐、Owner 自动迁移或 Auth 主备能力；上面的三机地址用于部署示例。
