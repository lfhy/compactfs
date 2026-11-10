# replica：元数据与应用 Authority 的适配

继承[存储层约定](../AGENTS.md)与[根约定](../../AGENTS.md)。

- `Engine` 真正实现 `meta.Engine`，将 Update 的确定 edits 提交到共享 `authority.Authority`；构造时注册 Apply 和 native watermark。不保留旧 `meta.ReplicatedEngine` API 或转发。
- 批次编码、原子修改及 marker 属于 `meta.PrepareReplication` / `ApplyReplication`；本包只连接 Authority 的注册、串行提交、读屏障和错误边界。`meta.ErrReplicationSequence` 在此转换为 Authority 的序号错误。
- 不实现 AsyncUpdater：Namespace RAM 只能在 Authority 确认提交及本机持久 Apply 后发布。namespace 与 placement 继续共享同一个有序应用日志；全局序号跨域/abort 允许跳号。
- 构造成功后 Engine 拥有 base，Close 只关闭一次；Authority 仍由组装方拥有。Base 是借用视图，直接访问绕过准入；Snapshot 必须已经持有 Authority 屏障，不能递归取得 gate。
- 本包不拥有监听端口、文件服务、后台共识或 native 格式。调用方先停请求和共识 Apply，再关闭 Engine。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/replica ./fs/meta ./fs/cluster/authority ./fs/cluster/backup ./cmd/...`，复制、取消及关闭回归追加相关包 race。现有 Authority 集成测试覆盖真实 HTTP、native 重建、完整/单空间恢复及提交失败；目录迁移不改变 wire、批次限制或确认边界。
