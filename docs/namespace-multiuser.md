# 可选多用户与命名空间设计

状态：设计，尚未实现。当前版本已有 AK/SK 的 HMAC 认证、整卷 `client` / `reader` 权限和精确对象 STS，但没有用户命名空间隔离、账户管理命令或交互输入 SK 的挂载参数。现行可运行命令见[部署指南](gateway-auth.md)；本文的新增字段和命令均为拟议接口。

## 用户就是命名空间，AK 是登录凭据

一个用户对应一个命名空间，命名空间有独立的文件树、卷、配额和历史。一个命名空间可以拥有多组 AK/SK，例如同一用户的笔记本、服务器和只读任务各使用一组，分别轮换或停用。无需再引入一套用户名和密码体系：AK 是登录账号，SK 是用于 HMAC 的密码材料。

| 模式或名称 | 设计行为 |
| --- | --- |
| `multi_user=false`，默认 | 只有默认命名空间，沿用现有卷；挂载仍须通过 AK/SK 认证 |
| `multi_user=true` | 按已认证 AK 的归属选择命名空间；多个用户共用 Gateway、Meta 服务和 Data/Compress 节点池 |
| 空名字 `""` | 默认命名空间，兼容旧配置中没有用户字段的情况 |
| `root` | 默认命名空间的显式别名，与空名字对应同一个固定 NamespaceID |
| 其他名字，例如 `team-a` | 开启多用户后显式创建的独立命名空间 |

空名字不代表空 AK、空 SK 或匿名登录；`root` 也不产生集群管理权限。集群管理员与 Meta、Data、Compress 的服务身份独立于文件用户，不能用一个名为 `root` 的用户替代管理员。此处命名空间与宿主 Linux UID/GID、FUSE 的属主映射分别管理。

AK 在集群内唯一，每个 AK 只属于一个 NamespaceID。挂载不指定命名空间时，由 AK 的已登记归属决定；旧凭据迁移到默认空间，因此原挂载命令仍然打开原卷。可选的命名空间参数用于核对预期空间，不能把 AK 切换到另一个用户。显式指定空名字或 `root` 都要求该 AK 属于默认空间；未知、停用或不匹配的空间直接拒绝。

## 状态与职责

| 记录 | 必要字段 | 权威归属 |
| --- | --- | --- |
| Namespace | 固定 NamespaceID、名称/别名、VolumeID、状态、配额配置 | Meta，进入同步主备 WAL |
| Credential | 全局唯一 AK、SK、NamespaceID、`client` 或 `reader` 权限、有效期、停用状态、Revision | 独立 Auth 的持久身份库 |
| Session | CredentialID/AK、Revision、NamespaceID、VolumeID、权限、连接 ID、期限 | Meta 认证后创建的有界临时状态 |
| 对象授权 | NamespaceID、VolumeID、目标 Data、对象、操作、plan/upload/attempt、期限及现有代数 | Meta 批准，Auth 签发，Data 本地校验 |

NamespaceID 不随用户改名、增删 AK 或地址变化而改变。名称只用于展示和查找，不能直接拼接成磁盘路径或对象键。AK 负责区分登录凭据，NamespaceID 负责资源归属，二者都保留在审计信息中；多组 AK 访问同一文件树，不依赖目前初始化时通用的 `client` / `reader` Principal 字符串来隔离用户。

下图为拟议运行结构，虚线表示共享服务池，不表示不同用户可互读：

```mermaid
flowchart LR
    K1["team-a: AK-1 / SK-1"] --> G["Gateway 集群"]
    K2["team-a: AK-2 / SK-2"] --> G
    K3["team-b: AK-3 / SK-3"] --> G
    G --> M["Meta: 认证后绑定 NamespaceID"]
    M -->|"身份查询 / 精确 STS"| A["Auth: AK 到 NamespaceID"]
    M --> N1["team-a runtime: 文件树 / placement / quota / cache"]
    M --> N2["team-b runtime: 文件树 / placement / quota / cache"]
    N1 -.-> D["共享 RF3 Data 池: 按命名空间隔离对象"]
    N2 -.-> D
    N1 -.-> C["共享 CPU / FPGA Compress 池"]
    N2 -.-> C
```

Meta 继续决定文件版本、租约和放置，Auth 决定 AK 是否有效及其用户归属，Gateway 只发现服务并转发。网关 peers 不是账户数据库，也不参与命名空间或身份库的一致性决策。

## 挂载前验证 SK

沿用现有 WebSocket AUTH 的 HMAC-SHA256；XXH3-128 继续用于数据校验。客户端使用 SK 签名，不把 SK 当作明文登录字段发送给 Gateway 或 Data。外置 Auth 的现有身份查询会把该身份的验证材料交给受信 Meta，不能把它描述成 Meta 永远不接触 SK。

```mermaid
sequenceDiagram
    actor U as 挂载用户
    participant C as cpfs mount
    participant G as Gateway
    participant M as Meta
    participant A as Auth
    U->>C: AK + 输入 SK，或读取私有凭据文件
    C->>G: 建立控制连接
    G->>M: 转发 WebSocket
    M-->>C: HELLO: cluster / node / 随机 ConnID
    C->>M: AUTH: AK、可选空间声明、HMAC(SK, 握手字段)
    M->>A: 查询 AK、空间归属、权限及有效状态
    A-->>M: 身份及验证材料 / 拒绝
    M->>M: 验 HMAC、核对空间并固定 Session 作用域
    M-->>C: 带 HMAC 的 READY + NamespaceID / VolumeID
    C->>C: 验 READY 后才发布 FUSE/NBD 挂载
```

图中客户端与 Meta 的消息经 Gateway 透明转发；客户端不直接调用 Auth 的 `identity.lookup`，该内部接口仍只允许 Meta 服务身份。

新增的可选空间声明及 READY 中最终的 NamespaceID/VolumeID 必须参加签名。握手继续绑定协议版本、集群/服务身份、随机 ConnID 和序号；请求 ID、操作、完整控制负载继续使用现有消息认证。Meta 从 Auth 的 AK 记录取得空间归属，不信任客户端自行指定的 NamespaceID。会话认证成功后不能逐请求换空间，打开另一个用户的空间需要另一组凭据和连接。

SK 继续采用现有随机密钥材料，满足当前凭据长度要求，不把短的人类口令直接当作 SK。密码提示在发布挂载和后台化之前完成：输错 SK、账号不存在、空间不匹配或 Auth 不可用均使挂载失败，不能悄悄创建本地卷或转入默认空间。后台服务使用私有凭据文件；交互 SK 不进入命令行、普通服务 TOML、日志或自动挂载任务。客户端连接存活期间仍需要签名材料，不能宣称握手后立即丢弃 SK 即可继续当前协议。

## 首版隔离边界

首版选择每个命名空间一个独立的 `core.Access` / `clusterfs.Server` runtime，以及独立的 metadata、placement、quota 和缓存状态目录；共同接入 Meta 复制权威和 Data 节点池。Meta 在认证后、处理任何 inode 请求前选择 runtime。这里不是简单给路径加一层 `/team-a`：即使两个卷都有 inode 1，也必须分别解析，句柄、租约、目录游标、去重任务和缓存都不能串用。

各 runtime 的 namespace/placement WAL 域也带 NamespaceID，仍由同一主备权威排序，不能重复使用当前单卷域名覆盖另一用户。缓存、活动 runtime、连接和任务队列受整机总预算约束；只有会话、句柄和后台任务都排空后才能回收某个 runtime，不能按用户数量无限增加内存或提前关闭正在使用的文件系统。

WAL 回放不能依赖某用户已经挂载：启动 Recover 前必须能解析命名空间目录和各空间的 namespace/placement 域，按日志顺序恢复它们；runtime 缓存回收不删除持久域或其回放能力。创建先持久登记域再发布资源；删除保留有序墓碑和回放所需域，不能提前丢弃历史依赖。只有完成相关域的恢复与 Data 门禁确认后才开放该空间。

所有读写计划和对象描述增加必需的 NamespaceID/VolumeID。STS、HEAD/GET/PUT 的请求认证、回执、代理转发和压缩任务都保留并实际比较相同作用域；票据签名有效而空间不符也要拒绝。当前 `Grant.VolumeID` 只是可选字段，验证器没有完成上述隔离；仅加一个 JSON 字段不能算实现。

Data 的持久对象键、descriptor 和暂存上传也绑定作用域。元数据中的引用、placement 和去重键至少使用 `(NamespaceID, VolumeID, objectID)`；首版只在同卷内去重，不复用其他用户的命中结果或泄露其他空间的对象存在性。不同 AK 属于同一空间时仍共享文件和正常去重。跨用户物理去重留待有独立引用授权模型后再做。

备份、history、restore、stat 和 sync 同样显式选定空间；普通用户只能操作自己的空间，集群管理员才能执行跨空间维护。NBD 选择的是已授权空间内的块卷，FUSE 和 Afero 使用同一远程会话边界；本机 FUSE 权限选项不能代替服务端用户隔离。

## 可选配置与挂载体验

以下是拟议接口，当前二进制尚不接受 `multi_user`、`--namespace`、`--ak` 或 `--ask-sk`。已有 `--cluster-credentials` 的文件式挂载继续保留。

```toml
# 拟议：Auth 的公共/实例配置，只放模式，不放用户 SK。
[auth]
multi_user = true
```

```bash
# 拟议：AK 决定 team-a，--namespace 进一步核对归属；终端隐藏输入 SK。
cpfs mount -gw gw-a:7420 --namespace team-a --ak AK_TEAM_A_LAPTOP \
  --ask-sk --foreground /mnt/team-a

# 拟议：默认空间也需自己的 AK/SK；省略空间与显式 root 可指向同一卷。
cpfs mount -gw gw-a:7420 --namespace root --ak AK_DEFAULT \
  --ask-sk --foreground /mnt/default
```

模式由集群管理员在部署时选择，Meta 与 Auth 必须核对一致。客户端不能自行开启或关闭多用户；关闭模式时拒绝非默认空间，不把已有用户折叠到默认卷。省略命名空间与显式空字符串在 API 中要可区分，前者采用 AK 归属，后者要求默认空间。

## 创建、轮换、撤销与恢复

命名空间资源只有 Meta 一处权威；先在 Meta 的 WAL 内创建独立空卷，再在 Auth 中持久登记指向它的 AK。跨服务失败可以留下尚无凭据的空卷，不能让身份落到另一已有用户或自动创建默认卷。停用/删除先禁止 Auth 继续认证和签发，再排空会话及在途授权，最后停用卷；删除 AK 不删除用户文件，新增 AK 也不复制整份数据。

独立 Auth 当前状态库只持久化认证代数，用户身份仍来自启动 JSON。落地本设计时需要版本化的持久身份记录、单写者锁和备份恢复接口，不能把账户增删当成修改 Gateway TOML，也不能声称它已受 Meta WAL 复制。首版保留一个身份库写者，不增加独立 Auth 自动选主。命名空间绑定不允许给现有 AK 原地改用户，迁移时创建新 AK。

常规轮换为：给同一空间添加新 AK/SK → 客户端换用新凭据并验证 → 停用旧 AK。每组凭据有独立 Revision，停用一个 AK 不影响同空间的其他 AK。Meta 使用有期限的认证会话并向 Auth 续期，而不是每个 chunk 查询身份；Auth 失败时不接受新会话/新 STS，已有会话在续期边界停止。会话最长存活及 STS TTL 决定撤销生效上界，配置必须明确；单纯从身份表删除 AK 不会瞬间撤销 Data 手中的旧 STS。需要立即隔离时沿用现有全局代数、Data gate ACK 和 fencing 流程。

为使单 AK 停用真正阻止新票据，Meta 代用户调用 `token.issue` 时必须携带原始 AK/CredentialID、Revision 和 NamespaceID，Auth 再次核对其当前状态、权限及 grant 归属，不能只凭通用 `principal="client"` 或已认证 Meta 的服务角色签票。后台任务使用明确的服务身份和目标空间授权，不能借系统路径绕过用户撤销。已发出的在途 STS 仍按其原范围和期限处理。

Meta 的命名空间目录、各卷镜像及 Auth 的凭据/状态需要分别备份并在恢复时核对 NamespaceID、VolumeID 和代数；恢复旧身份库不能重新启用已停用密钥。当前 Meta 协调备份不包含独立 Auth 身份库，新增身份恢复必须保留原代数库和有效的撤销记录。不能把其他用户的备份恢复到同名但 ID 不同的空间。

共享 WAL 下的管理员完整备份要在同一屏障捕获空间目录、全部相关卷镜像和 authority 状态；普通用户备份只导出本空间的数据及引用，不包含其他空间的全局 WAL。单空间回滚必须作为新的受复制变更提交，不能替换一个旧镜像后沿用当前全局日志序号；整个集群的离线恢复才重建匹配的全局检查点及新代数。

启用前要升级并核对 Meta、Auth、客户端、Data 和 Compress 的协议/能力与持久格式，所有执行对象授权的节点必须拒绝缺失或不匹配的空间作用域；不允许旧节点忽略新增字段后继续处理多用户请求。

对象描述和 ObjectID 也需要格式迁移设计：给旧 descriptor 直接加空间字段会改变其表示哈希，不能再声称旧引用自然有效。首版可为固定默认 NamespaceID 保留专用旧格式读取适配，按原编码验证旧 ObjectID，并用持久升级标记将这些对象仅归属原默认卷；只有新协议中默认空间的授权可从该卷已有引用进入此适配。新用户和新格式写入使用显式带作用域的新对象键/描述，不解释无空间的旧对象。这样原默认卷可渐进重写，不要求一次搬完全部数据；若实现不提供该适配，启用前就必须显式离线迁移，不能静默重算 ID 或把旧对象分给新用户。

## 实现和验收顺序

1. 增加版本化 NamespaceID、凭据归属和默认空间兼容规则；停机升级与模式校验先完成。
2. 完成 Meta 空间资源、Auth 持久多 AK 管理和签名握手绑定，先验证输错密码时挂载尚未发布。
3. 接入按空间独立的 runtime、STS、Data/Compute 作用域和共享导出；禁止跨空间去重。
4. 补轮换、撤销、备份恢复和真实多用户回归，再开放模式开关。

验收至少覆盖：同一空间两组 AK 互见文件、只读 AK 拒写、两个空间相同路径/inode/hash 仍隔离、空名字与 root 为同一空间、未知空间无默认回退、错 SK/旧握手重放被拒绝、盗用其他空间的句柄/计划/STS 被拒绝、单 AK 撤销与 Auth 重启后仍有效、旧协议节点拒绝加入，以及 FUSE/Afero/NBD 的相同认证边界。本轮只更新设计与部署文档，不以已有单卷回归证明多用户能力。
