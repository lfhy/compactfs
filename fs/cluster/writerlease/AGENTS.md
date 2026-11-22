# writerlease：持久 Writer Lease 与 Fence

继承[集群层约定](../AGENTS.md)和[根约定](../../../AGENTS.md)。

- Lease 事件与 Meta namespace/placement 进入同一个 Authority 加权 Raft 日志；Acquire/Renew/List/RevokeSelection/Validate 使用 leader 进程内由构造时墙钟锚点加单调 elapsed 得到的稳定租约时钟，选择过期/被替换 ID 并安装新租约；同 ID、同 owner 的请求重试幂等刷新 epoch，其他 owner 不能复用 ID。进程内 wall-clock 向前或向后跳变不改变 TTL、续租或 admission 边界；Apply 按日志顺序重建，不依赖 follower 时钟。
- 范围是半开字节区间；不同窗口可并行，Exclusive（扩长、append、truncate 等）与同 inode 任意范围冲突。FenceAll 推进持久 generation 并清空旧 token，新服务激活后先调用。
- `Validate` 只读取 applied 状态，由严格元数据 Engine 在共享 Authority gate 内执行；不能从 Validate 再调用 Transact/Check，否则会递归取门禁。Release 失败可安全等待到期，但不得继续发布旧映射。
- Validate 同时核对 token 自带的 Fence，不能只比较 RAM 中的当前 generation。
- 产品管理只通过 `writerlease.revoke|fence|list` 认证 RPC，并强制 `admin` 角色；`node.*`/`authority.*`/`backup.*` 的装配方式不能绕过。`RevokeSelection` 在一个 Authority prepare 内选择并撤销，禁止上层 `Snapshot` 后逐条 Revoke；admin 的 exact revoke 必须携带非零 `{id, epoch, fence}`，`FenceRequest` 必须携带 list 观察到的 `expected_fence`。
- revoke 事件 version 2 保存已校验 targets，version 1 acquire/renew/release/fence 继续可读；未知 version/op 或 version/op 错配必须 fail closed。旧 binary 不能读取 v2 revoke，回滚使用升级前 Authority journal/备份。
- 无 native 模式升级：普通启动从 Raft Apply 重放；离线恢复验证调用 `Authority.ReplayDomain` 只重放 committed lease 事件，历史 domain 必须有真实 applied watermark。旧日志中没有事件即为空状态。日志压缩/快照仍需沿用 Authority 的现有边界。
- `SnapshotState` 是完整 domain 镜像，不只保存活动 lease：包含绝对 `Expires`、全局 `fence/epoch` 与 applied Authority 序号。`RestoreSnapshotState` 只接受 fresh manager，校验版本、容量、lease owner/range/fence/epoch 和 watermark 单调关系；重复恢复或回退镜像必须拒绝。恢复后仍须由 Authority 校验 apply 序号/domain watermark，不能先裁剪 WAL 再声称 recovery。
- `New` 自动注册 Authority snapshot participant。`CaptureSnapshot` 要求 cut 的 domain/applied 与完整状态精确相等，`RestoreSnapshot` 要求 payload applied 与 cut 相等且 manager 为 fresh；真实加权 Raft 测试已覆盖 snapshot 后 tail 只 Apply 一次、活动 lease/绝对期限恢复及已撤销 token 仍 stale。
