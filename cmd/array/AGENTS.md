# cmd/array：阵列修复命令

继承[命令约定](../AGENTS.md)。

array repair --all/--key 在原配置校验后取得 metadata writer 锁，只打开 backend，不创建 core 或 codec worker。已有 DB 校验持久布局；DB 丢失可先修对象后 rebuild。失败报告已完成数量，不把部分修复当成功。

array lock inspect/remove 是停写后的精确残留 owner-lock 控制面。两者都先取得同一 metadata writer 锁，因此活动本地 core/mount 会拒绝执行；必须存在已初始化 metadata、有效卷格式和匹配的 array backend identity，并使用 `ArrayConfig.OpenExisting`，不创建成员目录、spool 或 superblock。inspect 只读并输出逻辑 key、物理 lock key、主成员身份、marker SHA-256 与长度；remove 还要求 `--fingerprint` 和显式 `--yes`，先重新 inspect 并比较公开摘要，再交给 backend 的 opaque marker 条件删除。变化、缺失、非 32-byte/非 owner 对象或不支持能力都 fail closed。该锁不覆盖其他机器写进程；命令不能判断 owner 是否存活，也不是在线 takeover/fencing。文档与验证必须保留“先停止全部本地和分布式 writer”的前提。

验证：`CGO_ENABLED=0 GOWORK=off go test ./cmd/array`；跨命令接线执行 `go test ./cmd/...`，生命周期或并发变更追加对应包的 `CGO_ENABLED=1 GOWORK=off go test -race`。残留锁测试须覆盖活动 metadata writer 拒绝、inspect 不改 metadata、stale fingerprint 保留 marker、精确 fingerprint 删除，以及 metadata 缺失时零 backend 初始化。
