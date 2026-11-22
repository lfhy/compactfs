# 加权 Raft 与跨区域网关部署

`cpfs server init` 默认建立独立的 Meta、Auth 单成员 Raft 组；未填写成员时将自己加入，权重 1、优先级 100。多机部署只初始化一次，再分发每个服务自己的身份、一次性投票文件和配置。MetaServer 组装 namespace/placement 状态机，AuthServer 组装身份状态机，共识核心不按服务角色分支。

## 拓扑与 region

```mermaid
flowchart LR
  C[客户端] --> N[Nginx TLS 入口]
  N --> GA
  subgraph A[region A]
    GA[Gateway A：唯一公网入口]
    MA[Meta A1 / A2]
    AA[Auth A]
    DA[Data / Compute A]
    GA --> MA
    GA --> AA
    GA --> DA
  end
  subgraph B[region B]
    GB[Gateway B：唯一公网入口]
    MB[Meta B]
    AB[Auth B]
    DB[Data / Compute B]
    GB --> MB
    GB --> AB
    GB --> DB
  end
  GA <-->|HMAC 控制 RPC / HTTP 数据流| GB
  MA -.->|经两个 Gateway 的共识复制| MB
```

Gateway 只负责发现和转发，投票身份始终属于具体 Meta/Auth 成员。跨网关转发连接服务的 owner Gateway，只有 owner 连接其私网服务。Meta、Auth、Data、Compute 可只监听回环或私网地址，公网仅开放网关入口。程序内使用明文 HTTP，同一端口承载 WebSocket RPC 与 HTTP body；需要 TLS 时由 Nginx 管理证书并终止 TLS。

`region` 是可选网络区域标签，默认空字符串。不填写参数、TOML 和服务身份 JSON 的 region 也能正常启动，例如 `cpfs gw --port 7420`。网关和服务都未指定时保持空标签，不要求至少三个 region；三个健康 Data 节点即使都未标区域，仍可组成 RF3。region 为空的 Meta 保持原副本读取顺序，不增加同区偏好。

网关通过 `--region` 或 `[gateway].region` 设置，空标签的服务注册继承本机网关 region；Data/Compute 将其传播到 Meta 注册表。服务身份 JSON 中的 `region` 可显式覆盖。已有 TOML 区域可通过 `--region=` 清空。标签和稳定 NodeID、ClusterID、NamespaceID 分开，不是授权凭据，也不进入对象 ID。Data 放置在健康、容量足够的节点中先分散 region，再按稳定容量/权重排名补齐 RF3；未标 region 的节点属于同一未知区域。Meta 配置自己的 region 后优先从同区的有效副本读取，故障仍回退其他副本。

投票权重、选主优先级与 Data 容量权重分别配置。region 不改变 quorum；示例中 A 放两个等权 Meta，A 全区丢失时 B 只有一票，不能继续提交。需要跨区容灾时应按实际故障域安排投票成员和权重。

## 首次部署

以下使用两个网关、三个等权 Meta。成员地址指定外部可达的网关物理服务前缀，Meta 本身无需公网端口：

```bash
cpfs server init --directory ./credentials --data-nodes 4 --compute-nodes 1 \
  --meta-server https://gw-a.example \
  --meta-raft-members 'meta-a1@https://gw-a.example/v1/services/meta/meta-a1@1@100,meta-a2@https://gw-a.example/v1/services/meta/meta-a2@1@80,meta-b@https://gw-b.example/v1/services/meta/meta-b@1@60' \
  --auth-raft-members 'auth-a@https://gw-a.example/v1/services/auth/auth-a@1@100,auth-b@https://gw-b.example/v1/services/auth/auth-b@1@80,auth-c@https://gw-a.example/v1/services/auth/auth-c@1@60'

cpfs gw --host 0.0.0.0 --port 7420 --advertise https://gw-a.example --region a
# 在 B 启动自己的 Gateway 后，将两端组网。
cpfs gw join -gw https://gw-a.example https://gw-b.example
```

网关 mesh key、实例 TOML 与 Nginx 的 WebSocket/HTTP stream 配置见[网关部署](gateway-auth.md)。每个服务的 `-gw` 应连接本机或本区域的 owner Gateway；Nginx 位于网关前时，`--advertise` 使用其他区域实际可达的域名。

在 A1 分发 `meta-a1.json` 与 `meta-a1.raft-bootstrap.db`，在同机分别启动自己的 Meta/Auth/Data。每个进程拥有独立目录和端口；示例只展示一份服务，其他成员使用自己的身份、状态路径和对应网关：

```bash
cpfs auth --cluster-config ./credentials/auth-a.json \
  --state /data1/cpfs/auth-a.db --host 127.0.0.1 --port 7430 \
  -gw http://127.0.0.1:7420

cpfs server meta --cluster-config ./credentials/meta-a1.json \
  --metadata /data1/cpfs/meta-a1/namespace.db \
  --cluster-index /data1/cpfs/meta-a1/placement.db \
  --authority-directory /data1/cpfs/meta-a1/authority \
  --listen 127.0.0.1:7410 --external-auth \
  --auth-server http://127.0.0.1:7420 -gw http://127.0.0.1:7420

cpfs server data --cluster-config ./credentials/data-1.json \
  --directory /data1/cpfs/data-1 --listen 127.0.0.1:7411 \
  -gw http://127.0.0.1:7420

cpfs mount /mnt/cpfs --server https://gw-a.example \
  --cluster-credentials ./credentials/client.json --data-route proxy
```

Data 自动发布 owner Gateway 的 `/v1/services/data/{id}` 入口；Compute 使用 `compute`。不需要给每个 Data 配公网域名。默认 Meta/Auth 入口只路由当前 leader；物理服务前缀允许访问 follower 的复制 RPC，业务请求仍由该服务的 quorum 门禁拒绝。网关记住已见的最高共识 generation/term，不会因新主租约暂时缺失而退回旧主。

## 提交、切主和重建

权重总和为 W，选举、提交和线性化读均要求严格超过 W/2。`5,1,1` 的权重 5 节点可以单独形成多数，另外两台不能；因此确认副本数取决于权重。`priority=0` 不参选但正权重仍投票，`weight=0,priority=0` 只学习。正优先级影响等待时间，不能绕过日志新旧检查，不会抢占健康主节点。协议详情见[加权 Raft](weighted-raft.md)。

Meta 的 namespace 和 placement 共用一条确定日志。写入确认 RF3 Data 对象、加权多数持久日志与本机 native Apply；读取通过当前 term 的新 quorum 屏障。少数派不能发新计划、签新票据、续节点租约或发布文件版本。已经授权的不可变数据流可在票据有效期内完成，不把网络分区称作撤回已交付的字节。

主节点故障后存活多数自动选举并追齐日志，无需外部 fencing 脚本。新主重新接收节点注册，至少三个可用 Data 就绪后开放文件服务。旧主回归时修正未提交尾部并追赶。每次新 term 或不确定提交后重新激活都重建本机文件服务，避免复用旧缓存和会话；失败的修改不自动重放，客户端须查询结果再决定重试。

首次启动消费一次性 `*.raft-bootstrap.db`，正常重启保留状态目录。之后单个节点丢盘时先作为恢复态，只有排除自身的存活加权多数确认领导、本机追齐提交前缀且持久绑定同 term 投票后，才能恢复投票。native 数据库丢失可由完整应用日志重建。丢失权重多数、所有日志或唯一单节点磁盘时不能凭空恢复，需可信灾备材料。

Data 后台 repair/rebalance 会校验源对象与签名回执，然后通过同一共识日志发布 RF3 新位置；有健康备用容量时可自动恢复副本数。只剩不足三台 Data 时不确认新 RF3 写入。无需等所有历史配置 Data 重启；新盘 incarnation 必须重新上传，不能复用旧盘回执。

Auth 的严格灾备、账号退休与离线 `raft-init` 见[Auth Raft](weighted-auth.md)。[Meta 灾备恢复](weighted-meta-recovery.md)须保留已校验完整应用 journal，再为新共识组生成全部成员的 genesis 投票材料；不能只把空 Raft 组指向旧 native DB。当前固定成员不支持在线修改票权，完整日志默认不自动压缩；具备现有 active snapshot/leader/watermark/proof 条件时，可由默认关闭的 admin-only [显式 Raft WAL 前缀回收](distributed-operations.md#显式-raft-wal-前缀回收)处理，不承诺文件缩小。Raft 模式在线物理 GC 尚未接入跨 leader 删除 fencing，启动时拒绝开启，避免旧主删除新主引用的数据。

## 验证

三节点真实 HTTP/WebSocket 测试覆盖加权分区、同 term 投票持久化、未决写、旧主读写拒绝、native 丢失与空盘重建。独立 Auth 覆盖退休 AK、撤销记录、严格灾备后再次自动换主。

跨两台物理机、仅网关开放 NIC 的实际日志与完整校验见[跨机回归](weighted-crosshost-validation-20261109.md)。这些是功能与一致性回归，不是公网链路峰值吞吐；旧版本的本机吞吐样本不能当成新多数派路径的结果。

读屏障在保持新 quorum 确认的前提下取消稳态逐读 noop，组件对照、确认边界和原始样本见[读屏障测量](weighted-raft-validation-20261109.md)。仓库验证使用：

```bash
CGO_ENABLED=0 GOWORK=off go test ./...
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster ./fs/cluster/auth \
  ./fs/cluster/backup ./fs/cluster/gateway ./fs/cluster/authority \
  ./fs/cluster/placement ./fs/cluster/files ./cmd/...
```

没有第二台测试机器时，可用 [三进程 TCP 分区 runner](multiwriter-quorum-validation.md) 的 `--local-only` 验证 quorum、SIGKILL、丢盘和 RF3 替补；该模式不连接 SSH，不修改宿主网络。
