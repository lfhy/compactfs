# namespace：共享空间名称与标识规则

继承[存储层约定](../AGENTS.md)与[根约定](../../AGENTS.md)。

- 本包只定义 `CanonicalName` 与 `ValidID`，由账号配置、Auth、Meta、placement 和备份直接使用；不管理账户、catalog、持久状态或传输，不保留 cluster 旧函数的转发/别名。
- 展示名 TrimSpace 后，空名和 `root` 都表示默认空间。其他名称保持原大小写；最多 64 字节，以 ASCII 字母/数字开头，其余允许字母、数字、点、横线和下划线。
- 不变 opaque ID 与名称分离：默认空 ID；其他 ID 最多 128 字节，仅 ASCII 字母、数字、横线、下划线。不得将名称规范化作为账户授权，也不得将 ID 当作路径。
- 不引入 fs/cluster、元数据、网络或 codec 依赖。codec 的独立 wire 校验继续保持不依赖 fs；相同 ID 语法由现有跨层契约回归验证。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/namespace ./fs/cluster ./fs/meta ./fs/cluster/auth ./fs/cluster/data ./fs/cluster/backup ./cmd/...`，覆盖默认别名、非法边界、catalog 唯一性、隔离和备份。纯迁移不改变现有规则、范围或持久编码。
