# fs：共享文件系统存储层

继承[根开发约定](../AGENTS.md)。本目录负责文件系统相关能力，目录本身不增加聚合 Go 包。

## 分层与依赖

- `core` 协调文件读写、缓存、配额和后台提交；`meta` 提供命名空间、事务引擎与确定复制批次原语，不依赖集群或共识。
- `replica` 真正适配 meta.Engine 与 clustermeta.Authority，拥有注册、提交、读屏障和 base 生命周期；`namespace` 仅共享空间名称/opaque ID 纯规则，不管理账户和存储。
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

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/... ./export/... ./cmd/...`；涉及并发时对受影响层追加 race，修改流程同步更新 `codemap/`。

- cluster提供RPC/STS/Registry和持久门禁，clusterdata提供不可变对象与签名流，clusterstore管RF3、region分散与加权修复，clusterfs实现共享远程core.Access。clustermeta通过独立utils/raft核心承载namespace/placement统一应用日志，独立Auth使用另一组；选举/提交/线性化读均需严格加权多数。Gateway不投票，丢盘节点须排除自身由存活多数确认并追齐后恢复票权。Raft在线物理GC尚未开放跨leader删除fencing。

- clusterauth 用bbolt事务和不可变内存快照提供身份管理、资源策略与精确STS，签票只接受Meta，admin管理独立授权；主备和备份保持代数/撤销前缀。它不拥有文件版本/placement，不替代clustermeta的提交与门禁。

- clustergateway 维护对等网关成员、服务租约和 HTTP/WS 路由；成员发现不是 quorum 或元数据一致性。租约反熵不得续期，持久 peers 不含长期签票密钥。
