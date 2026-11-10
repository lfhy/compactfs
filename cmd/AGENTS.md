# cmd：命令、配置与组件组装

继承[根开发约定](../AGENTS.md)。这里连接 CLI 与公开包，不承载存储算法。

## 架构与入口

- `commands.go` 提供 `Main`、mount、quota、format、config 和 codec 选择；`format.go` 在存储所有权锁下展示卷结构参数与实际引用的 codec。
- `backend.go` 统一 mount/blk/quota 的 Local/S3 选择、参数与 TOML；backend 同时支持本地根目录与 S3 URI，S3 支持显式 AK/SK/token 或 SDK 凭据链、auto/path/virtual 寻址。文件与块模式分别使用 storage.s3 和 block.storage.s3，config show 必须隐藏两组凭据。
- `blk.go`、`blk_device*.go` 负责块导出命令和设备归属；`worker.go` 配置独立算法进程。
- `diagnostics.go` 连接 stat/log/sync 控制接口；`prediction.go` 解析预测参数。
- `storage_lock_*.go` 防止同一元数据状态被多个写进程同时占用。
- fuse.go 统一 mount 与 setup/new/mkfs 的 FUSE 专属权限参数/TOML：uid/gid 默认 -1、掩码为八进制字符串、default_permissions 默认 true；不把挂载身份映射作为 daemon 降权或 core/Afero/blk 共享存储 option。完整参数随 daemon 和 @reboot 保留，创建配置前校验 ID/掩码范围。
- allow-other 的 CLI 默认值按有效 UID 判断：root 开启、普通用户关闭，CLI/TOML 显式值优先。setup/new/mkfs 保存解析后的值；回归须分别以 root/非 root 运行并核对默认、显式开关及配置覆盖，不修改宿主 /etc/fuse.conf。

## 开发思路

- 新参数用 `github.com/lfhy/flag` 统一绑定 CLI 与 TOML，保持零配置启动和 FUSE/blk 共用配置逻辑。
- `-c/--config` 可省略，默认使用 DefaultConfigPath 返回的用户 ~/.compactfs/config.toml；setup/new/mkfs 将它用作输出，其他配置入口用作输入。显式 -c 覆盖默认，CLI 字段覆盖 TOML；显式文件不存在时须报错，不能回退到默认卷。history 的默认加载和真实恢复以隔离用户目录回归验证，文档的默认用法不得让 -c 看起来必填。
- mount/blk 的通用存储组装转换成 fs/option 的同一组选项；新增能力同时检查公开 Go 配置和 Afero 的使用入口，不能只写命令行开关。选项和各导出对应关系维护在 fs/option/README.md。
- 构造顺序与逆序关闭成对维护；初始化中途失败也要关闭已创建组件并释放锁。
- 业务能力下沉到对应公开包，命令只做校验、组装和结果展示。
- worker 的 `GOMAXPROCS` 仅影响算法子进程；设备别名只能清理由当前进程创建的对象。

- `metadata.go` 提供 backup create/list、离线 compact/rebuild；命令替换元数据前取得 storage 所有权锁，多卷恢复必须明确选卷。缺本地元数据而存在 backend 备份时拒绝静默初始化。

- mount/blk 的 chunking 与 chunk-min/avg/max 绑定各自 compression/block 配置；format 输出持久策略。raw 窗口仍是 chunk-size，不把 CDC 目标大小混入缓存容量和 NBD 几何。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd`；配置、默认值或 CLI 行为变化同时更新 README 和相应使用文档。

- directory-page-size 统一绑定 storage.directory_page_size / block.storage.directory_page_size，转换为 option.WithDirectoryPageSize；范围 1..4096，配置优先级与其他 storage 参数一致。

- stat 的人类/JSON 输出包含独立 FUSE metadata callback 计数，解释查询前后增量；不能把 daemon 未收到请求的 VFS 命中计为数据库命中。

- metadata_engine（auto/bbolt/pebble）与 metadata_cache_bytes 由 metadata_engine.go 统一绑定 storage/block.storage；mount/blk 用 WithMetadata 交给 core 管理，format/quota/维护命令用相同 meta.Options。auto 不转换旧库，已有路径类型不匹配直接报错。
- metadata_transfer.go 提供离线 metadata export/import/migrate；源/目标锁、路径不嵌套、不覆盖、保留源库。export 用 core 处理 raw 依赖，migrate 裸引擎要求先排空。切换配置不自动执行；新 metadata 路径使用新 raw owner/cache。backup/rebuild 使用通用镜像和所选 native 引擎，compact 使用引擎原生回收。维护前排除活动 writer。

- backend.go 还组装 ArrayConfig：storage.array / block.storage.array 支持 Local/S3/Memory 混合成员。成员数组用 UnmarshalKey 读取，CLI 可覆盖几何参数；所有配置文件入口支持 -c。config show 递归隐藏数组中的 S3 凭据。

- setup.go 提供 setup/new/mkfs：交互或 --yes 创建新配置和新卷，--config-only 延迟初始化；0600 原子 NOREPLACE 发布，不覆盖已有 metadata，初始化在存储锁内再次检查。完整 mount 参数必须保留，位置挂载点和 CLI 覆盖 TOML。
- daemon.go/daemon_unix.go 用 re-exec+Setsid 后台启动，不在 Go runtime 内直接 fork；继承完整参数/cwd/环境，通过专用 FD 等待实际挂载就绪。显式 -c 默认 daemon，--foreground 可覆盖；所有启动失败/超时必须返回错误并回收本次子进程。
- service.go 管理当前用户 crontab @reboot；service enable/disable 与 setup/mount 的 --auto-mount 复用。按绝对配置路径去重，保留其他任务，读表失败不得当空表覆盖；跨进程锁序列化本程序修改。cron 与 shell 分别处理百分号/引号，拒绝换行/NUL，保存实际程序、配置、cwd 与显式参数，开机强制 daemon 并关闭 auto-mount/new-volume。enable 不立即挂载，disable 不卸载，默认不碰 crontab；测试只用替身，不能注册测试卷到真实用户 crontab。
- unmount.go/unmount_linux.go 提供 umount（别名 unmount），从默认/指定配置的 fuse.mountpoint 或位置参数选目标；Linux 核对 compactfs mountinfo 身份和同步期间 mount ID，backend sync 失败不卸载。成功后等待同一程序的 CLI 挂载进程退出；不 kill/lazy/force。service 和 umount 是 CLI 生命周期功能，不加入 core 的存储 option。

- array_command.go 提供离线 array repair --all/--key，--block 使用块配置；取得 metadata writer 锁后只打开 backend，不启动 core/codec worker，已有库必须匹配布局。缺失本地库时可先修复对象再 rebuild；失败报告已完成数量，不冒充全阵列修复成功。

- config show 的递归凭据隐藏不依赖配置通过校验；错误类型的 AK/SK/token 也必须隐藏，不能比较不可比较的 map/slice 导致 panic。

- history.go 提供离线 list/show/status/prune（backend 模式仅 native DB；journal 模式先用 core 回放/提交原缓存日志）和 checkpoint/restore（共享 core，使用 CPU raw，不启动备份/FPGA）。所有操作取得 writer 锁并拒绝缺失 DB；--block 选择独立配置，--replace 才允许覆盖，--parents 可建缺少的目录。setup 引导和完整 mount/blk 均绑定 storage.history 的统一选项，默认关闭。

- --history-mode backend/journal、--history-journal-codec minlz/raw 与 --history-journal-bytes 统一绑定 storage.history/block.storage.history，setup/new 也保留完整选项。模式默认 backend；journal 是显式不同的 fsync 边界，CLI 不能暗改默认持久性。维护使用 CPU raw，处理 pending 日志后方能列出完整版本。

- history list/show 查询文件版本；rollback 是 restore 的同一实现别名，保留 writer 锁、--version 或路径 --at 的明确选择、--replace 显式覆盖和目标 preimage 保护。回滚不自动卸载用户挂载或降低缓存一致性要求；README 给出卸载/查看/另存或替换/重新挂载的完整步骤。

- history list/versions 接受单个卷内位置路径，等价 --path，默认递归查询历史子路径（含已删），--recursive=false 仅自身；位置路径与旗标冲突须报错。show/rollback 给定路径须和版本原路径一致，另存用 --to，不可忽略路径误恢复其他文件。

- rollback/restore 路径 --at RFC3339 走 core.RestoreHistory，与 --version 互斥；--dry-run 预览，--plan-bytes 有界摘要，--restore-temp-dir 指定镜像临时目录，错误也输出已确认进度。目录按时间递归恢复，单目录 ID 只在 --recursive=false 恢复自身。checkpoint /dir 默认走 CheckpointTree，JSON 按行输出；不冒充整树快照或在线恢复。

- `cluster*.go` 组装 init/meta/data/compress/gateway/promote；init 生成独立0600身份，Meta 保留Registry和统一WAL主备，兼容模式内置Auth，显式网关模式默认使用独立Auth。paired Meta 外层持metadata锁至runtime关闭，注入namespace时不得重复加锁。主备恢复、所有配置Data持久gate ACK后才激活；compute注册/epoch变化也先gate ACK。Gateway无签票密钥并拥有升级连接。可选Linux supervisor调用真实fence/provision并等待同步与门禁后自动切换；promote实际执行外部fencing，替换standby空库全WAL重放，配置发布失败可按同FenceID重试收尾。

- `cluster_init.go` 的 init 支持可选 --multi-user、--namespaces 和 --namespace-keys；后者为每个默认/命名空间生成1..16组独立client/reader AK/SK，named catalog最多63个加默认空间，ID随机且不由展示名拼路径。保留client.json/reader.json第1组，额外默认组使用client-2.json等，named组使用client-NAME-1.json等；同空间的多组密钥绑定同一Principal/NamespaceID。服务保留一致初始catalog，独立Auth启动后以持久账号DB为准并支持在线更新；不能逐机重新init或覆盖已有身份。

- Data 传输对象范围、回执序列化、响应证明与签名 header 统一复用 `fs/clusterdata/auth.go` 的公开规范；cmd 只组装身份校验、Issuer 和授权策略，不另存 wire/schema 副本。

- `cluster_backup.go` 提供 `server backup create/list/restore`。create 只接受 admin RPC，在文件服务 quiesce 和统一 authority barrier 内捕获三镜像，释放屏障后才上传独立 Local/S3 backend；restore 先验证 manifest、三库序号及每个对象的完整表示，再写全新目录并发布匹配新 incarnation/epoch 的 Meta 配置。members 文件只含 Data 连接与持久身份；恢复不代替 fencing，不覆盖已有目录或配置。

- 只有mount/blk允许storage.remote，离线维护拒绝远程配置，openStorage本身也拒绝远程参数，不能退回本地默认卷。server meta校验chunk-size不超过当前Data单对象8MiB上限。

- mount/blk 的 --data-route direct|proxy 共用 RemoteConfig；direct 每次 Write 已等待 RF3 与元数据提交。server compress 的 worker/FPGA 参数复用现有算法基础，网络/队列成本可配置，失败回退 CPU。真实进程测试由 CPFS_COMPUTE_BINARY 显式指定产品二进制，缺少变量时不冒充进程验证。

- `distributed_services.go` 组装顶层 auth/gw；全局 -gw 可在命令前后出现，默认127.0.0.1:7420；没有显式网关或远程凭据的本地卷保持本地。service_config.go 使用正式依赖 `github.com/lfhy/flag v1.1.3` 的原生 ConfigFiles，按默认值、全局配置、服务公共文件、端口实例、显式-c、CLI的顺序覆盖，不再维护旧版兼容解析。端口选择与实例校验共用该原生配置入口，gw join只更新实例peers。外置Auth模式只保留Meta复制身份本地，客户端/节点Lookup及所有STS必须经Auth，失败不本地回退。

- Meta及离线恢复通过fs/replica.NewEngine组装复制Engine，meta只提供确定批次/marker原语；空间名称/ID校验直接复用fs/namespace，不保留旧cluster函数。
- cluster_init.go生成可选namespace与多组初始AK/SK；cluster_namespaces.go按认证空间组装独立core/缓存，借用同DB的meta/placement scope，默认router拥有子服务生命周期。关闭先停全部文件服务再关cores和根DB；全部quiesce后一次authority barrier捕获v2协调备份。默认空间保留旧布局；MultiUser拒绝namespace:v2能力缺失的Data/Compute及遗漏持久catalog的配置。没有交互密码。
- cluster_auth_manage.go提供auth namespace/key管理，admin身份经独立Auth真实RPC授权。key create/rotate仅将SK写入0600且拒绝覆盖的--out配置，列表不含SK；支持client/reader/admin，Meta/Data等服务AK需按角色维护。admin轮换先创建并保存新AK再禁用旧AK，保存失败保留旧入口；轮换当前admin的--wait用新配置。--wait必须等待Meta向配置Data及在线compute安装持久撤销门禁，失败说明Auth已提交但ACK未齐。
- auth backup create离线独占--state并流式写0600新文件；restore仅新DB，要求更高epoch及新incarnation，默认永久退休全部用户AK并保留审计/配额，只能重发新AK。native marker归0并保留RecoverySourceSequence，两Auth使用一致恢复seed与全新HA目录；旧Auth必须全fence，不能接回旧WAL。服务/admin保留用于控制面恢复，后续撤销需最新可信配置/日志对账并轮换管理密钥；CLI输出明确该策略，不用旧JSON复活AK。
- cluster_namespace_backup.go提供server namespace-backup create/list/restore。create经admin RPC复用完整quiesce/保护根/capture再筛选单scope；list不混淆整库备份；restore取得当前namespace writer锁、校验当前三库代数，以当前所有租户状态为基底，只回退选中空间，输出全新目录与新Meta配置。恢复保留当前WAL前缀并追加确定scope替换记录，空standby可重放全部租户；默认64MiB有界批次、失败不发布半库，仍需停止旧Meta/导出、fencing及新代数Data ACK后启动主备。备份保护根按current+selected并集，不回退已发布的较新备份保护。

- cluster_backup_protection.go 在共享 namespace WAL 保存 pin→物理 backend 身份/manifest key/digest 的生命周期，并复用维护 Serial；capture 的 Begin 已持 Serial，上传回调自行取得。活动/崩溃未完成/未知 PUT 结果保守保留；明确未尝试发布的结束 capture 可释放；已发布备份只有绑定位置的 Get/Stat 均缺失后才跨捕获的全部 scope 释放，部分失败留记录重试。server backup protect 导入 legacy manifest 根，reconcile 有界分页对账；两个 RPC 只允许 admin，位置标识不保存凭据。默认 namespace 离线回滚必须合并 current+selected 的保护及生命周期 bucket，不能回退新保护。
- 恢复镜像自带的未完成、未绑定 pin 可由 admin 显式 `server backup protect --key` 读取可信完整 manifest 后关联原 ProtectionID；仅非 active 且位置未绑定或完全相同才复用，其他物理副本使用独立 pin，不能覆盖旧位置。无 manifest 的 unknown 状态继续保留，reconcile 不自动猜测发布完成。

- cluster_accounts用一次冻结的entries+sequence完成全节点撤销ACK，不能返回中途周期刷新后的更高游标。在线namespace的缓存/codec/core创建成功后再持久发布catalog；可信Auth改名按稳定ID对账，更新已初始化空间的catalog与备份Header，不提前发布未打开的账户。

- cluster_auth_checkpoint.go在停止的提升路径导出同一native marker的完整Auth DB与完整WAL；克隆为相同HA generation的fresh follower，验证seq/head/digest后以整目录NOREPLACE发布state.db、state.db.authority及配置。目标冲突/取消/失败始终不激活新主，同FenceID重试先只读验证现有材料，不用旧JSONseed覆写退休用户；普通strict灾备归0与精确复制检查点保留marker不能混淆。

- cluster_http_lifecycle.go仅组装Data/Compute的HTTP生命周期：BaseContext继承服务ctx，closing与请求登记在同一锁内，停止后拒绝新请求。先取消全部已登记请求并停止/等待注册，再做10秒有界Shutdown，超时Close连接后仍join全部handler，最后才释放inventory、codec、设备与状态锁；10秒不是强制释放活跃资源的期限。真实TCP半包/取消/keepalive回归覆盖资源关闭必须晚于handler清理。

- cluster_raft_init.go使init默认生成独立单节点Meta/Auth weighted Raft组；显式--meta-raft-members/--auth-raft-members使用ID@baseURL@weight@priority的CSV。每成员独立Replica AK/SK，meta.json/auth.json指向对应首成员，非Meta凭据包含完整MetaServers种子；全体Auth角色的typed seed必须相同。每成员同时生成0600一次性<id>.raft-bootstrap.db，所有配置和初始hard-state统一拒绝覆盖、失败清理本次产物，不能在运行时以空盘直接恢复投票权。
- cluster_auth_raft.go的typed AuthServer在HTTP/复制接口就绪后启动共识，首条auth日志提交完整typed seed，普通Lookup/Issue/Admin均要求quorum屏障；动态网关租约公布物理ID、实时Role、Term和独立Consensus.Generation，不把发现当选举。停机先停止HTTP并Drain全部RPC，后停止Raft后台Apply，再关账号DB；Auth term变化不改STS signing generation。空Members从实际advertise地址加入本机，保留配置中的稳定GroupID和离线供给的独立物理身份。
- cluster_raft_recovery.go提供typed auth/server raft-init：仅在原voters已停止并隔离后创建离线新组材料，保留原身份/节点用途密钥/STS代数，生成新GroupID、递增discovery generation与各成员一次性hard-state；整目录0700/文件0600原子NOREPLACE，不修改nativeDB或旧WAL。Auth严格restore各副本使用同一备份/新signing generation，首条typed seed必须包含永久退休记录。Meta --journal冻结并校验匹配ClusterID/signing generation的完整稳定日志，逐成员有界生成包含全应用历史的RaftWAL，以便空native数据库重建；省略journal仅为空卷材料。

- cluster_gateway_dynamic.go续租时读取Meta/Auth实时角色和Raft term；物理副本ID独立，不能缓存启动角色。cluster_node_failover.go只为Data/Compute重连幂等node.register/heartbeat，按显式Meta、配置MetaServer、MetaServers及显式网关去重尝试，每次新连接先register；RPC握手/调用有界，停止取消并join，不能用于重放任何存储修改。Meta端仍须执行当前quorum门禁，发现地址不代表领导授权。
- Data/Compute 注册从网关 Discover 学习实际 Advertise 和 Region，将 ServiceEndpoint 公网前缀追加到 PublicEndpoints，不能直接把localhost的-gw种子发布给其他主机；显式 Config.Region 优先。Gateway 的 --region/[gateway].region 为空服务继承标签，跨公网仅需要公开网关端口，副本/数据私网端口经 owner 路由。
- region 默认空且不作为启动条件；未传参数、TOML空字符串及--region=清空已配置区域均须能启动并完成服务注册/发现。没有区域标签也可组成RF3，不把区域数当作副本数门禁。

- typed MetaServer先接收quorum门禁下的节点注册、安装持久门禁，再等待RF3后开放文件服务，不能让注册等待Active造成启动循环。文件/forward/后台issuer均使用Active门禁。新term或不确定结果后Activation改变须关闭旧文件服务并重建core；正常Commit/Apply水位差不退休。先停请求、后停Raft Apply、最后关借用native DB；多路复制RPC单次取消不能关闭整条健康WS。

- 固定成员共识直接使用公开 `utils/raft.Config/Member/Request/Response`；cmd 注入认证RPC，clustermeta 适配应用WAL与native状态机。初始化空组用 `raft.Initialize`，已有完整应用日志用 `clustermeta.InitializeWeightedRaftFromAuthority`，不保留旧核心API转发。
