# 高性能元数据与本地文件语义

Meta 的目标是专门处理命名空间、inode 属性、文件引用和并发可见性。FUSE 和 SDK 应共享同一套文件语义；压缩、对象传输及磁盘吞吐不能决定无关文件的属性查询延迟。本页区分当前实现和后续改造，当前兼容性以 [xfstests 实测](xfstests-metadata.md)为准。

## 职责与确认边界

目标运行流程如下；**Meta 仍包含下文列出的数据路径，图中分工尚未全部完成**。

```mermaid
flowchart LR
    C[FUSE 客户端：挂载进程] -->|命名与属性、小型读写计划| M[Meta：内存索引与事务]
    M -->|确定的元数据修改| R[Raft 多数派与本机 Apply]
    M -->|节点位置、范围与凭据| C
    C -->|不可变对象与持久回执| D[Data]
    C -->|可选数据转发| G[Gateway]
    G --> D
    M -->|签票| A[Auth]
    C -->|可选编码任务| K[Compress]
```

Meta 维护 inode/dentry、权限和属主、链接关系、大小与时间、chunk 引用及提交版本；服务层负责文件句柄、写租约和引用发布，placement 负责对象位置与副本确认。Data 负责对象存取和持久化；Compress 执行编码；Auth 负责身份和授权；Gateway 负责发现、连接和转发。Gateway 不成为第二份命名空间权威。

这里的客户端就是 FUSE 挂载进程。应用经过 Linux VFS/FUSE 调用它；集群挂载在进程内使用 `files.Client` 访问 Meta/Data，本地挂载直接使用 `core.FileSystem` 和 Namespace RAM 索引。嵌入式 Afero、blk 复用同一 Access 边界。可选热元数据缓存与订阅消费者由该客户端持有，随导出启动和关闭。

远端数据句柄使用 DIRECT_IO；默认客户端缓存 TTL=0 时内核属性/目录项 TTL 也为 0。现在可通过 `--client-metadata-cache-ttl` 在挂载进程显式开启有界属性、Lookup、目录页缓存，并让正属性/目录项租约使用同一 TTL；后台消费认证长轮询失效，溢出或换代后清空重取，写入不等待订阅者 ACK。TTL 默认为0，保持权威查询；显式缓存允许短暂陈旧，异步通知无法保证跨客户端线性一致命中，已经发出的内核租约不会主动回收。Namespace 变更还不能完整代表 core 尚未发布的 pending 大小和时间，这部分依靠 TTL 到期回源，不能宣称已实现完整事件覆盖。配置和边界见[客户端缓存](metadata-client-cache.md)。

Namespace 提供可选[有界变更游标](metadata-changes.md)：成功 RAM 发布后记录 inode/dentry 失效批次，属性及目录页可携带同一时刻的游标，覆盖或换代要求 RESET。files 已提供网络消费者，按连接代数、实例、authority epoch 和 cursor 失效本地缓存；完整 core pending 事件和远端内核通知尚未实现。

本地CLI独占、没有history/staging/direct时，已另行支持[内核元数据缓存](metadata-kernel-cache.md)：修改前推进内核属性版本，重叠快照回复TTL0，目录页依赖mtime/i_version失效。它利用唯一修改入口，不依赖Namespace异步订阅，不扩展到共享SDK或分布式挂载。

集群写入必须保留顺序：有效主节点接收请求 → 校验当前版本/租约与数据回执 → 元数据修改经多数派提交 → 本机数据库应用 → 原子发布 RAM 状态 → 成功回复。读者只能看到完整旧状态或完整新状态；已返回的成功修改必须对其后的强一致查询可见。失去多数派或主身份后停止准入，不能用地址缓存或凭据有效期代替新鲜的一致性检查。

本地引擎普通修改可先接受到有界写队列，再由显式同步建立持久化边界；集群复制引擎在共识确认后应用。两者的确认边界不能混写。普通操作成功、local fsync、backend fsync、集群多数派提交分别按实际路径描述，不能为了减少往返提前确认。

## 当前已经具备的基础

`fs/meta` 保存协议无关的 inode/dentry/ref，查询 RAM 索引不访问对象。数据库按 inode、dentry、单 chunk 独立记录；bbolt/Pebble 共用 Namespace，切换引擎不会自动去掉全量 RAM 索引。`LookupAttr` 不复制 manifest；属性更新和单块发布不重写整份 manifest。

`UpdateAttributes`、`UpdateFileChunk`、`ReplaceChunk`、`Update/Modify` 与 Link/Unlink/Rename/Exchange、孤儿回收、历史恢复、ClearChunks 在引擎接收期间只保持修改串行门禁，释放 RAM 索引锁，使其他内存查询可以继续。历史恢复的 Barrier/View 一并释放 RAM 锁；ClearChunks 保留同步完成边界。50ms 人为停顿、满队列及早期增量更新修复见[读锁证据](metadata-reader-progress-20261111.md)，完整拓扑路径与读写争用取舍见[拓扑修改验证](metadata-topology-progress-20261112.md)，均不是业务吞吐结论。SDK OpenFile 已移除只为查 inode/kind 而复制全部引用的路径，见[独立测量](openfile-metadata-performance-20261111.md)。

metadata schema v7 保存独立 atime/mtime/ctime、symlink 原始 target 和设备 rdev，显式设置时间和命名操作使用共享语义；默认 noatime 不给普通读取增加写事务。前台时间票据分别排序 mtime/ctime，延迟 chunk 完成不会覆盖较新的 chmod/link/utimens；历史、journal 和复制编码同步版本化，旧卷拒绝自动打开。时间戳最初合入 schema v4 的验证见[时间戳记录](metadata-timestamps-validation-20261112.md)，当前布局见[格式说明](format.md)。

目录读取采用有限页和名字游标；FUSE 虚拟 `.`/`..` 不写入持久命名空间。三种导出共用 core，FUSE/SDK 的命名与属性行为应一致；NBD 导出镜像文件的数据和同步接口，块设备上由客户机文件系统维护自己的目录和 inode。

## FUSE 挂载进程的内存副本

本地 FUSE 直接查询同进程 Namespace RAM 索引。集群挂载由 `files.Client` 缓存正查询并接收失效，不增加独立服务。当前三层状态如下：

1. **尚未实现**完整 core pending 事件：需要组合 Namespace cursor 与 pending cursor。`currentAttr` 合并 Handle/staged 的大小和时间，这些 RAM 可见变化也须在原状态锁内记录失效，包括后续提交失败但 RAM 已改变的情况。不能只在 files RPC 成功回复后补发事件；当前显式缓存依靠 TTL 到期回源。
2. **已实现** files 认证长轮询，响应绑定命名空间、卷、实例、authority epoch 和连续 cursor。等待释放守卫，返回重新检查门禁；发布者只追加记录、不等待 ACK。每会话一个等待者、每服务最多64个；当前传输整个命名空间的有界失效，尚未按活跃inode过滤。
3. **已实现** 客户端有界正属性/Lookup/目录页 LRU，共享条目/字节预算。断连、RESET、换代、feed过期清空并回源；本端修改和晚到RPC有代数隔离，关闭取消并等待订阅退出。FUSE 内核失效通知尚未实现；严格远端仍零TTL，显式缓存才发放正 TTL 租约并允许有界陈旧，默认保持权威读取。

强一致模式中，新 Getattr、Lookup、负查询和新目录页仍需权威 RPC。另一客户端可能已完成写入，而当前挂载尚未收到通知；异步订阅本身不能证明新鲜。卷格式等常量、句柄身份和同一次枚举已取得的页可以复用，但不能由此推导当前名字或属性仍有效。以后可用带 Gate 的批量版本校验减少回复和合并读取，仍保留一次权威往返。

## 当前仍会限制 Meta 的路径

以下是源码审计结果，尚不是业务瓶颈占比测量：

| 路径 | 当前行为及影响 |
| --- | --- |
| 每空间常规控制 RPC | `files.Server.handle` 的 `s.mu` 覆盖 Gate 和整次常规请求（metadata.changes 等待除外）；等待 inode 锁、STS、网络或校验时，会阻塞同空间其他控制请求。MaxInflight=64 不代表这些请求并行 |
| direct 读/写计划 | `ExternalSnapshot` 同步该文件的可变数据，并等待共享元数据引擎的同步屏障；启用 history journal 时还处理 journal。之后复制完整引用列表，`ExternalVersion` 对整 inode/manifest 序列化和 hash，而一次计划只使用一个 chunk |
| direct 提交 | `CommitExternal` 比较完整版本并调用 `Namespace.Modify`；Modify 已释放等待期间的 RAM 索引锁，但整份 manifest 复制、版本计算、修改串行门禁及服务层控制请求锁仍保留 |
| 已存在对象识别 | `StoredReference` 为判断编码读取对象头；远程 placement 的 `Get` 当前先取得完整对象。CDC 提交还会读取并解码完整 window，校验原文 hash |
| 代理与后备协议 | 常规集群客户端优先 direct；经 Gateway 的 Data proxy 可以绕开 Meta。但 Meta 仍提供 `/nodes/` 转发、`/v1/files/` body 路径，并为每空间组装完整 core/codec runtime |
| 一致性往返 | Gate、元数据屏障、签票可能分别触发新鲜的 authority 检查；需要按阶段测量，再设计绑定 term/applied 前缀的复用，不能直接用 TTL 跳过 |

具体实现见 [files/server.go](../fs/cluster/files/server.go)、[direct.go](../fs/cluster/files/direct.go)、[core/external.go](../fs/core/external.go)、[placement/store.go](../fs/cluster/placement/store.go) 和 [Meta 组装](../cmd/server/namespaces.go)。

去掉编码探测之前还需要统一 canonical ref：通用 backend 路径的 placement descriptor 把 opaque payload 标成 raw，而 direct 路径保存实际文件编码。当前不能直接取 placement 的 Codec 字段代替真实表示验证。

## 后续实施顺序

1. 已将 Update/Modify、拓扑修改、孤儿回收、历史恢复及 ClearChunks 补入释放等待期 RAM 锁的路径，保留修改串行性、回滚、取消和 CAS；ReadDirPage 已改为有序 RAM 分页，不等待修改门禁或 Barrier，整份 manifest 准备、备份和维护路径也不属于无阻塞查询保证。
2. 拆分服务的会话/句柄登记短锁与 inode 操作锁。请求先取得资源引用，关闭/reap 等待使用者退出；准入、租约/term 校验、快照屏障和拓扑操作锁序必须一起验证。不能仅删除 `s.mu`。
3. 数据 body 的公网转发集中到 Gateway；Meta 的去重编码识别与 CDC 校验逐项移交给受信任的 Data/Compress 验证流程。只有等价校验和持久回执存在后才能提交引用，不能只删除 Meta 上的读取。
4. 将每 chunk 计划中的整文件版本 hash 改为受事务保护的版本机制；属性、截断、命名变化、后台替换和失败重试的失效规则必须完整。随后再评估合并同一次操作的一致性屏障。

这些改造和本地语义补齐并行规划，但各自分步验证、提交。后续业务测量分别记录 metadata RPC、Gate/共识、签票、对象校验和 fsync 的等待；区分同 inode 与不同 inode、冷/热目录、同步方式、并发和错误。正式性能对照使用独立目录，并与其他硬件负载错开，保留原有挂载和块设备。

## 本地语义的未完成部分

早期小型 xfstests 列表在两引擎上均为 7 PASS / 4 FAIL / 4 NOTRUN；该历史基线保留在原始报告，不能作为当前修复后的结果或完整 POSIX 兼容性证明。

- **时间戳**：当前 schema v7 保存独立 atime/mtime/ctime；共享 core、FUSE/Afero 与远端传递显式 setter，默认 noatime。命名操作同事务维护父目录 mtime/ctime 与源/幸存目标 ctime；数据发布按 Namespace.WriteStamp 的运行期顺序合并，旧任务不能覆盖更新更晚的属性事件。原始历史、备份及复制使用相同版本门禁，旧编码明确拒绝。打开 inode 被 detach 后保留时间顺序状态，直到最终回收；本项仍须按实际测试范围评估兼容性。
- **打开后的删除与覆盖**：共享 core 已支持名字先消失、旧文件 FD 继续访问同一 inode、打开目录被覆盖后 fstat；Nlink=0 的持久 orphan 在最后前端 owner 与可变 RAM/raw 持久化任务结束后回收数据引用、raw pin 与额度。备份/引用扫描保留其数据，启动先恢复 journal 再清无主 orphan。远端目录引用绑定会话；失效 term/新 runtime 不延续旧 FD。FUSE cwd/O_PATH 的独立引用生命周期仍需补齐，不能把 generic/035 通过等同于完整 POSIX 兼容。
- **链接与特殊节点**：共享层与 FUSE/远端已支持 symlink、设备节点、socket/FIFO 和原子 renameat2 NOREPLACE/EXCHANGE。设备节点默认 nodev，可显式开启 dev；设备访问和 IPC 都由挂载客户端的主机内核执行。持久xattr已接入共享core/meta、FUSE及远端，具体权限与未支持的file capability见[扩展属性](xattrs.md)；ACL、FUSE cwd/O_PATH 的独立生命周期仍未补齐，Afero 部分路径边界也不能由内核用例推导。

目标体验包含原子命名操作、共享硬链接属性、完整目录遍历、准确错误和同步语义；网络文件系统仍有网络与共识延迟。性能优化以这些行为不退化为前提。
