# 独立 Auth 与对等网关集群

`cpfs gw` 启动网关；`cpfs auth` 启动独立身份认证和 STS 签发服务。`cpfs gw join -gw A B` 请求 A 与 B 对等互联；继续把 C 加入任一成员后，三个网关会交换成员与服务租约。没有父子网关关系，也不通过网关成员数量决定 Meta 主节点。

## 全局入口与配置层次

`-gw` / `--gw` 可在命令前后使用，裸 `host:port` 等价于 `http://host:port`，默认 `http://127.0.0.1:7420`：

```bash
cpfs gw -port 7420
cpfs gw -port 7421
cpfs gw join -gw localhost:7420 localhost:7421
cpfs -gw localhost:7421 gw join localhost:7422
cpfs auth -port 7430 -gw localhost:7420
```

每种服务按以下顺序覆盖：内置默认值 → `~/.compactfs/config.toml` → 服务公共文件 → 端口实例文件 → 显式 `-c FILE` → CLI。例如网关的公共文件为 `gateway.toml`，7420 端口的实例为 `gateway-7420.toml`；Auth 对应 `auth.toml` / `auth-7430.toml`，Meta/Data/Compress 对应 `meta` / `data` / `compress` 前缀。缺失的默认文件忽略，显式指定而缺失的文件报错。

先以全局文件、公共文件、显式配置和 CLI 的 `port` 选择实例文件；旧 `--listen IP:PORT` 本身不选择端口实例文件，需要时同时传 `-port`。实例文件中的 `port` 必须与选中端口一致。数组整体覆盖，实例里的 `peers` 替换公共 `peers`。明确指定 `-c ''` 可禁用配置文件层。

全局 `~/.compactfs/config.toml` 示例：

```toml
[cluster]
gw = 'http://127.0.0.1:7420'
```

公共 `~/.compactfs/gateway.toml` 示例：

```toml
[gateway]
host = '127.0.0.1'
peers = ['http://127.0.0.1:7421', 'http://127.0.0.1:7422']
```

实例 `~/.compactfs/gateway-7421.toml` 示例：

```toml
[gateway]
port = 7421
advertise = 'http://127.0.0.1:7421'
peers = ['http://127.0.0.1:7420']
```

`gw join` 与成员同步会将学到的 peers 原子保存到本机 `gateway-PORT.toml`，保留其中其他配置；不改公共文件。重启时读取 peers 并重连，服务租约则由各服务重新注册。多机部署时设置可达的 `host` / `advertise`，不能向其他主机公布回环地址。管理与注册 API 面向可信内网；可用 `[cluster].mesh_key` / `--mesh-key` 为全部网关和注册服务配置相同的管理共享密钥。

## 启动独立 Auth 与存储

先在新目录生成角色凭据，不覆盖已有身份：

```bash
cpfs server init --directory ~/.compactfs/cluster \
  --meta-server http://127.0.0.1:7420 --standby-server http://127.0.0.1:7415
cpfs gw -port 7420
cpfs auth -port 7430 -gw localhost:7420
```

Auth 默认读取 `~/.compactfs/cluster/auth.json`；可用 `--cluster-config` 或公共 `auth.toml` 的 `[auth].credentials` 覆盖。持久认证代数数据库默认位于该凭据目录的 `auth-PORT.db`，可用 `--state` / `[auth].state` 明确指定。服务仍以明文 HTTP/WS 运行，公网 TLS 由入口代理终止。

Meta、Data 和 Compress 通过 `-gw` 注册，并通过任一网关连接 Meta：

```bash
cpfs server meta -gw localhost:7420 --external-auth \
  --cluster-config ~/.compactfs/cluster/meta.json \
  --metadata /data1/cpfs-demo/namespace.db \
  --cluster-index /data1/cpfs-demo/placement.db \
  --listen 127.0.0.1:7410 --codec raw --worker-mode local \
  --cache '' --writeback=false --metadata-backup=false
cpfs server data -gw localhost:7421 \
  --cluster-config ~/.compactfs/cluster/data-1.json \
  --listen 127.0.0.1:7411 --directory /data1/cpfs-demo/data-1
```

其余两个 Data 使用各自身份、端口和目录。此处 `meta.json` 是单 Meta 开发示例；生产主备仍使用 `meta-a.json` / `meta-b.json` 和[同步主备部署步骤](distributed-runtime.md)。新模式指定 `-gw`（或在服务配置中设置 `[cluster].gw`）时，Meta 默认使用外置 Auth；`--external-auth=false` 可显式选择兼容模式。旧 `server gateway --upstream` 和未启用外置认证的旧部署继续可用。

公共 `meta.toml` / `data.toml` 可在对应 `[meta]` / `[data]` 表设置 `credentials`、`listen`、`port`、`advertise` 等；卷参数继续使用已有 `[storage]` / `[compression]` 等表。各进程仍需独立持有自己的状态目录。

客户端有身份凭据时可省略 `--server`，使用全局网关入口：

```bash
cpfs mount -gw localhost:7421 --foreground \
  --cluster-credentials ~/.compactfs/cluster/client.json \
  --data-route direct /mnt/cpfs
```

`blk serve` 共用相同入口，FUSE/Afero/blk 的文件确认边界保持一致。显式配置 `[cluster].gw` 与 CLI `-gw` 都选择远程入口；未指定凭据时使用 `~/.compactfs/cluster/client.json`。没有显式网关且没有远程配置的挂载仍使用本地卷。CLI `--server` 优先于 `-gw`，CLI `-gw` 优先于文件中的远程地址。SDK 仍以 `option.RemoteConfig.Server` 显式传入任一网关地址。

## 权威、故障与切换

网关发现 Auth、Meta、Data、Compute 并路由 HTTP/WS。成员同步只保存服务注册的原始到期时间，不替下线服务续租；持久 peers 是启动种子，不是元数据副本或 quorum。请求修改不会因代理错误自动重放。Meta 继续独占 inode 版本、写租约和 placement，通过原有统一 WAL 持久提交。

外置 Auth 模式下，客户端/节点握手身份查询与新 STS 签发必须经过 Auth；Meta 不以本地完整身份表绕过它，也不在 Auth 失败时本地签票。物理 Meta 复制身份仍可本地认证，以便恢复。Data 本地验证已发 STS 的 HMAC、范围与持久门禁；网关不获得签票密钥。

Auth 只为其启动配置中精确的 epoch/incarnation 签票，RPC 调用方不能自行提升认证代数。Meta 完成外部 fencing 和手动提升后，必须同步更新 Auth 并使用原状态文件重启：

```bash
cpfs auth -port 7430 -gw localhost:7420 \
  --cluster-config ~/.compactfs/cluster/auth.json \
  --authority-config /path/to/promoted-meta.json
```

`--authority-config` 必须属于同一集群。持久状态拒绝旧 epoch 和同 epoch 不同 incarnation，不能删除状态文件来绕过门禁。网关按已注册 Meta 的 leader/epoch 路由，不代替 Meta 的 Recover/Activate、Data ACK 或 fencing。

回归证据见[验证报告](gateway-auth-validation-20261109.md)。回归入口为 `scripts/verify-gateway-cluster.py`：三个实际网关、独立 Auth、Meta、RF3 Data 和双 FUSE，覆盖成员持久化、跨入口 direct/proxy、Auth 故障拒绝与重启、网关重启后重新发现。回环网络功能结果不代表物理跨机吞吐。
