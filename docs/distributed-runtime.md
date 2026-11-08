# 分布式开发拓扑

已实现可运行的单 Meta、多个 Data 和可选 Gateway。Meta 内含 Auth/Registry，独占 namespace 与对象位置索引；三个 export 共用 `core.Access`，远程客户端不维护第二份 Namespace。当前文件内容经 Meta 中转，Data 后端按 rendezvous 为每个对象选三个不同节点，并行保存同一表示，收到三个持久签名回执后同步位置索引。

这是[完整设计](distributed-design.md)的第一条可回归路径。**Meta 同步主从、fencing/切换、客户端直连 Data 的文件版本计划、写租约、远程压缩调度、修复/迁移与协调备份仍未实现**。不能把本开发拓扑作为高可用版本部署。注册的 FPGA 等 capabilities 目前只是发现信息，编码仍由 Meta 现有 codec/worker 执行。

## 在一台机器验证

以下命令使用 `cpfs`（安装时指向 `compactfs` 的符号链接）。各服务保持前台，在独立终端启动。示例仅使用新建测试目录：

```bash
mkdir -p /data1/cpfs-cluster-demo
cd /data1/cpfs-cluster-demo
printf '' > storage.toml
cpfs server init --directory credentials --data-nodes 3 --meta-server http://127.0.0.1:7410

cpfs server meta -c storage.toml --cluster-config credentials/meta.json \
  --listen 127.0.0.1:7410 --metadata meta/metadata.db --cluster-index meta/objects.db \
  --cache '' --writeback=false --metadata-backup=false \
  --codec raw --worker-mode local --chunk-size 1MiB --sync-mode backend

cpfs server data --cluster-config credentials/data-1.json --listen 127.0.0.1:7411 --directory data-1
cpfs server data --cluster-config credentials/data-2.json --listen 127.0.0.1:7412 --directory data-2
cpfs server data --cluster-config credentials/data-3.json --listen 127.0.0.1:7413 --directory data-3

cpfs server gateway --listen 127.0.0.1:7420 --upstream http://127.0.0.1:7410
mkdir -p mount-a mount-b
cpfs mount -c storage.toml --foreground --server http://127.0.0.1:7410 \
  --cluster-credentials credentials/client.json mount-a
cpfs mount -c storage.toml --foreground --server http://127.0.0.1:7420 \
  --cluster-credentials credentials/client.json mount-b
```

Meta 先监听注册接口，至少三个 Data 注册后才打开存储并就绪。`/healthz` 在等待节点或不足三个有效租约时返回 503。多机部署时把 `--listen` 改为适合的监听地址，Data 用 `--advertise http://内网IP:端口` 注册，`--meta-server` 覆盖引导地址；离线为各机器分发其角色凭据。客户端使用 Meta 或 Gateway URL。Data 可带 `--public-domain https://example.com/nodes/data-1` 公布第二入口；当前该能力用于对象客户端和 Meta 后端的入口竞速，尚未接通文件客户端绕过 Meta 的 direct 模式。

角色 JSON 文件以 0600 创建且拒绝覆盖。client/reader 只持自身 AK/SK，Data 只持本节点身份和节点密钥，Meta 持签票与身份配置。Gateway 不需要这些密钥，默认经 Meta 的 `/nodes/{nodeID}` forward 发现 Data，不另建 Registry 或数据库。

## SDK 和块导出

```go
storage, err := clusterfs.Open(ctx, option.Config{},
    option.WithRemote(option.RemoteConfig{
        Server: "http://127.0.0.1:7420",
        CredentialsFile: "credentials/client.json",
    }))
// 检查 err；停止所有适配器后 storage.Close()。
view, err := aferoexport.New(storage)
```

相同 storage 可传给 `export/fuse.Mount`、`export/afero.New`、`export/blk.Open`。CLI 块导出使用 `cpfs blk serve --server URL --cluster-credentials client.json`；块卷仍只允许一个客户端负责块内文件系统的一致性，不提供集群文件系统锁。只读配置使用生成的 `reader.json`，块导出同时指定 `--read-only`。

CLI/TOML 共享 `storage.remote.server/credentials`，blk 为 `block.storage.remote.server/credentials`。远程卷参数由服务器决定；客户端不会创建本地 metadata、raw cache 或算法 worker。普通本地入口 `core.New` 显式拒绝 Remote，避免错误使用配置。

## 确认边界与限制

- 控制面采用 WebSocket 和完整小消息 HMAC-SHA256；文件数据与对象数据采用同端口 HTTP body，短期 STS 绑定目标节点、操作和精确对象/长度/XXH3。bulk 不做 SHA-256 或逐帧 MAC。应用服务明文监听；Nginx 可在外部终止 TLS。
- 每个 inode 在 Meta 中共享一个文件状态并排序操作，客户端不缓存文件内容/属性，远程 FUSE Open/Create 使用 DIRECT_IO、属性/目录项 TTL 为零。控制 RPC 当前有全局状态锁，慢同步仍可能阻塞其他操作；扩展到高并发前应继续拆分。
- Write 返回仅表示 Meta 接受数据。无 raw staging 时 backend fsync 等待三副本、位置索引和 namespace 同步；启用 raw staging 时 `fsync local` 只承诺 **Meta 本机**可恢复，`fsync backend` 或显式 backend sync 才等待三副本。不得把接收 HTTP 完成当作持久确认。
- 读完整验证后才交付。写请求不自动重放；网络失败可能发生在服务端已应用修改之后。当前没有跨重连持久幂等事务，需调用方重新检查结果。
- 身份按整卷授予读写或只读；服务端尚无逐 inode POSIX ACL。可信客户端的 FUSE DAC 不等价于服务端权限校验。打开目标的 unlink/替换返回 EBUSY。
- 当前 CLI Data 的单对象上限为 8 MiB，server meta 拒绝更大的 chunk-size；库调用者可统一配置对象上限。离线 history/backup/export/repair 等维护入口拒绝远程配置，避免误开本地卷。
- Data 删除目前只移除位置索引，不删除 immutable 实体；尚无集群 GC、自动修复、容量权重调度或在线扩容迁移。三个节点是 RF3 最小拓扑；更多节点可分担不同对象，但同物理主机不提供主机级容错。
- **namespace 数据库与 `cluster-index` 都是唯一权威状态。** 当前单库 metadata backup 不能单独恢复位置索引，默认备份不构成集群灾备。完整备份需停止导出/写入并排空，关闭 Meta 后同时保留两库、匹配的集群配置和三个 Data 的实体；尚不提供在线协调快照或独立恢复命令。

真实回归工具：`python3 scripts/verify-cluster.py --binary bin/compactfs --mib 32`，使用新 `/data1` 目录，保留进程日志与 JSON。它验证单机多进程、真实 FUSE 与故障恢复，不是跨机网络基准。性能与确认边界见[本轮报告](distributed-validation-20261109.md)。
