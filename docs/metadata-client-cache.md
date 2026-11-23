# 挂载进程的远端元数据缓存

远端 FUSE 的 `files.Client` 可在挂载进程内缓存属性、Lookup 和目录页。命中在本机 RAM 返回，缺失从权威 Meta 拉取；后台通过现有认证 WebSocket 消费失效记录。Meta 仍负责修改、复制和持久化，写入不等待客户端确认通知。Afero、blk 的远端 Access 使用同一配置与实现。

默认 TTL 为 0，保持每次查询经过服务端门禁；默认 `Consistency=strict` 还拒绝 eventual 服务端。TTL 为 0 单独只表示不命中客户端元数据缓存，不能把显式 eventual 服务端的读取称为严格读取。显式开启缓存后允许另一个客户端修改完成到失效通知到达之间的陈旧读取；异步失效不能提供跨客户端线性一致的缓存命中。修改、文件数据、打开句柄的 Stat 和 fsync 确认边界不变。

```mermaid
flowchart LR
    V[FUSE / Afero / blk] --> C[files.Client 有界 RAM 缓存]
    C -->|缺失或过期：认证 RPC| M[权威 Meta]
    M -->|读取结果| C
    M -->|成功 RAM 发布| J[有界失效 ring]
    J -->|后台长轮询，无客户端 ACK| C
    M --> P[原有复制与持久化路径]
```

## 配置

```bash
cpfs mount /mnt/cpfs --server http://127.0.0.1:18080 \
  --client-metadata-cache-ttl 1s \
  --client-metadata-cache-entries 4096 \
  --client-metadata-cache-bytes 8MiB
```

server、身份和 namespace 参数继续按[部署指南](weighted-deployment.md)配置。对应 TOML：

```toml
[storage.remote]
metadata_cache_ttl = "1s"
metadata_cache_entries = 4096
metadata_cache_bytes = "8MiB"
```

blk 使用 `block.storage.remote`。SDK 在 `option.RemoteConfig.MetadataCache` 设置 `*option.MetadataCacheConfig`；nil 关闭客户端元数据缓存，服务端一致性仍由独立的 `Consistency` 决定。`WithRemote` 复制配置值，不保留调用者的可变策略指针。

非零 TTL 须在 `(0, 1m]`，条目上限为 1..65536，字节预算为 1..256MiB；SDK 的零条目/字节值分别取 4096/8MiB。三类缓存共用 LRU、条目和保守字节计费，计费不是进程 RSS 上限。仅远端存储可开启此策略。`--metadata-cache-bytes` 仍是服务端/本地 Pebble block cache，不能用它配置客户端缓存。

## 可见性和生命周期

- 仅缓存成功的正查询，不缓存负名字、xattr、readlink、数据或服务器文件句柄。Entry 去掉 chunk 引用、xattr 和 symlink target；目录页及返回值不共享可变 slice。
- TTL 从查询开始计时，命中不续期。缓存填充绑定连接代数及失效 epoch；修改后迟到的旧 RPC 不能重新填回。超过预算的结果不缓存。
- 本客户端修改开始和结束均清缓存；修改期间禁止填充。变更记录按 inode、实际父目录和名字依赖失效，覆盖硬链接属性、目录页和派生名字。服务端 core 的目录页合并已有的 pending 大小与时间，并保留实际别名。
- Namespace journal 尚未包含所有 core pending 属性事件。另一客户端尚未发布到 Namespace 的大小/时间可能保留至 TTL 到期；本模式明确允许这种有界陈旧，不能当作严格一致缓存。
- 断连、权限/门禁错误、服务实例或 authority epoch 改变、cursor RESET/覆盖都会清缓存。只有追平记录 Head 且 feed 健康才可命中；feed 健康期为 1 秒，逾期回退查询。客户端关闭取消并等待订阅退出，再最终清空缓存。

远端 FUSE 默认使用 0 的内核属性/dentry TTL。显式启用 `MetadataCache` 且直接使用保留该能力的 `files.Client` 时，普通 Lookup/Getattr 可发放同一正 TTL 的内核租约；这不启用 `FOPEN_CACHE_DIR`，数据仍为 `DIRECT_IO`。缓存被断连、换代或失效清空后，已经发出的内核租约不会被主动收回。客户端旧项在 TTL 即将到期时命中，随后仍可能发放完整内核 TTL，因此两层缓存的可见旧值窗口可接近 **2×TTL**；如果 RPC 或回复在途时间不受限、或显式 eventual 服务本身落后，不能把 2×TTL 当成无条件实时上界。

远端目录句柄跨 READDIR/READDIRPLUS 请求时会从上次消费的名字重新读取未消费页；同一次请求中仍可能与其他客户端修改并发。为避免迟到的旧目录属性将旧 inode/属性安装进内核，远端 READDIRPLUS 只返回目录项名字、类型、inode 和 cookie，`EntryOut` 保持零值，不预取属性或取得 lookup 引用；后续按路径访问通过普通 Lookup。修改与枚举并发时目录流不是全局快照：已消费名字之前插入的项可能不出现，到达 EOF 的句柄可一直保持 EOF，直到调用方 rewind/重开。普通目录项自身在并发变更期间也可能是旧视图。该策略牺牲远端 PLUS 属性预取，尚无本次性能对照；不影响本地 PLUS 快路径。

远端 `core.Access` 必须显式实现 `MetadataCacheTTL() time.Duration`。`files.Client` 未启用客户端缓存时返回 0，启用时返回其正 TTL；其他远端 wrapper 必须转发等价的客户端缓存策略。只暴露 `IsRemote=true` 而不暴露该能力的 wrapper 无法证明底层客户端没有正 TTL 用户态缓存，FUSE `Mount` 会 fail closed。零值本身不证明服务端的 `Consistency` 是 strict；负值或超过 1 分钟的 TTL 同样拒绝挂载。本实现未增加跨客户端内核失效通知，也未让数据读取绕过 Meta/Data 门禁。

## 失效传输

Meta 组装方为每个 Namespace 开启 1024 笔 RAM journal，向 files 服务提供 `ReadMetadataChanges`；复制服务另提供绑定 incarnation/epoch/term/activation 的缓存 epoch。服务端通过卷响应声明此能力；显式开启缓存但服务端缺少能力时连接失败，不静默退成无失效的 TTL 缓存。

`metadata.changes` 响应绑定 namespace、卷、随机服务实例、authority epoch 和连续 cursor。每页最多 128 笔，长轮询最多 250ms；每会话只允许一个等待者，每服务最多 64 个。等待期间释放请求锁与准入/权威守卫，25ms tick 仅对先前授权的目标做 RAM 窥探；交付前重新验证身份、准入和 Gate。空长轮询的开始与结束各检查一次 Gate，不能把这项开销描述成零共识成本。

当前传输命名空间级失效记录，客户端只清除已有缓存依赖；尚未在服务端按活跃 inode 过滤。溢出读者自行 RESET，发布者不遍历订阅者，也不等 ACK。journal 为易失状态，不替代复制日志或备份。

实现见 [files 缓存](../fs/cluster/files/metadata_cache.go)、[变更传输](../fs/cluster/files/metadata_changes.go)、[共享选项](../fs/option/metadata_cache.go)与[服务组装](../cmd/server/namespaces.go)。Namespace 记录契约见[变更游标](metadata-changes.md)，本地 RAM 查询见[目录索引](metadata-ram.md)。

2026-11-12 的挂载进程元数据缓存、RAM目录、默认PLUS与显式AUTO对照及验证范围见[集成实测](metadata-cache-validation-20261112.md)和[摘要JSON](metadata-cache-validation-20261112.json)。旧报告保留原版本与结果。
