# cmd/setup：新卷创建命令

继承[命令约定](../AGENTS.md)。

交互或 --yes 创建配置和新卷；new/mkfs 别名由根注册。配置 0600 原子 NOREPLACE 发布，拒绝已有 metadata；默认写配置后复用 storage.ParseMount 校验，再以 ForNewVolume 在 writer 锁内初始化。失败保留已发布配置供修正；config-only 不打开卷。FUSE/历史配置保存解析后的值，自动挂载调用 automount 真实发布。

按 level/members 选择 Local/S3/Memory 或 Array；成员支持本地路径、local:/path、s3://bucket/prefix 和 memory。配置生成不打开成员或格式化设备；已有本地文件系统通过成员目录接入。

共享 --statfs-mode logical|physical 保存为 storage.statfs_mode，默认 logical；只选择后续容量显示，不改变 quota 门禁、格式或阵列布局。生成后复用 storage.ParseMount 校验，配置和初始化必须保留同一解析值。

FUSE --direct-io 通过共享 FUSEConfig 保存为 fuse.direct_io，默认 false；config-only 的配置往返也必须保留显式 true/false。它仅选择后续本地 FUSE 缓存策略，远程挂载仍由适配器强制 direct，不改变新卷格式或 core 的写入确认边界。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/setup`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
