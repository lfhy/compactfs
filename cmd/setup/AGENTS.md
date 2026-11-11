# cmd/setup：新卷创建命令

继承[命令约定](../AGENTS.md)。

交互或 --yes 创建配置和新卷；new/mkfs 别名由根注册。配置 0600 原子 NOREPLACE 发布，拒绝已有 metadata；默认写配置后复用 storage.ParseMount 校验，再以 ForNewVolume 在 writer 锁内初始化。失败保留已发布配置供修正；config-only 不打开卷。FUSE/历史配置保存解析后的值，自动挂载调用 automount 真实发布。

--backend-type=spdk 使用共享SPDKFlags并生成storage.spdk，不生成本地members，不与RAID/EC几何混用。config-only不连接Unix服务；普通创建仅连接已有原生服务并初始化卷元数据，不格式化设备或启动SPDK进程。

--members 支持 spdk:/absolute/socket；非 single 布局生成 Array 的 SPDK 叶成员，single 生成普通 SPDK 配置。每成员连接上限和预期身份可在 TOML 的 members.spdk 设置，配置生成不连接服务；阵列算法与 Local 成员完全相同。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/setup`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。
