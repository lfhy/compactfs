# fs：共享文件系统存储层

继承[根开发约定](../AGENTS.md)。本目录负责文件系统相关能力，目录本身不增加聚合 Go 包。

## 分层与依赖

- `core` 协调文件读写、缓存、配额和后台提交；`meta` 提供命名空间与事务引擎。
- `option` 定义三种导出共用的配置类型与 `With*`；不依赖 core/export，不打开资源。新增共享能力先补通用选项，再核对 FUSE/Afero/blk 与 CLI/TOML。
- `format` 固定卷版本、chunk 边界、哈希和 codec 注册表标识；实际压缩格式仍逐 chunk 记录。
- `chunk` 处理内容寻址、去重和对象表示；`backend` 提供不可变对象存储接口及实现。
- `cache` 是编码对象缓存，`cache/reader` 是解码内存缓存，`cache/writer` 是持久 raw 缓存。
- `quota` 实现实时逻辑额度与用量分析。以上包由 `cmd` 或嵌入应用组装，供 FUSE、NBD 和 afero 使用。
- core 不依赖具体导出协议；quota 不导入 core；父 cache 不导入其 reader/writer 子包。

## 开发思路

数据持久化、引用发布、pin 解除与缓存淘汰必须有明确顺序。变更跨层语义时，
同时检查崩溃恢复、重试、并发覆盖和取消，保持独立本地写入与后台上传阶段。
卷格式、未知 codec 与旧卷判断必须显式失败，不能用当前配置猜测历史数据。
新增能力放在负责该语义的已有包，通用且只依赖标准库的工具再考虑下沉 utils。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/... ./export/... ./cmd`；涉及并发时对受影响层追加 race，修改流程同步更新 `codemap/`。

- cluster 提供 RPC/STS/Registry、持久 epoch/revision gate；clusterdata 提供不可变对象、持久inventory/保护租约及签名探测/转发/GC；clusterstore 管 RF3 位置索引、加权修复/迁移与有界GC；clusterfs 实现共享远程 core.Access、版本租约、直连和共享Admission；clustermeta 以统一 WAL 同步 namespace/placement 主备；clusterbackup 捕获协调镜像，支持完整与单空间恢复。cmd监督器自动触发的主备切换仍必须执行真实外部fencing及重建同步副本，不以两个节点的超时充当quorum。

- clusterauth 用bbolt事务和不可变内存快照提供身份管理、资源策略与精确STS，签票只接受Meta，admin管理独立授权；主备和备份保持代数/撤销前缀。它不拥有文件版本/placement，不替代clustermeta的提交与门禁。

- clustergateway 维护对等网关成员、服务租约和 HTTP/WS 路由；成员发现不是 quorum 或元数据一致性。租约反熵不得续期，持久 peers 不含长期签票密钥。
