# Auth quiesce proof

`fs/cluster/auth.Server.Quiesce` 在当前 Auth 进程已有的 catalog mutation mutex
上建立一个 callback-scoped barrier。`cmd/auth` 的 weighted、HashiCorp 和 paired
组装把这个 barrier 传给 `authority.AdminMigrationHandlerWithQuiesce`：fence callback
执行期间先读取 `QuiesceProof`，再安装同一 migration ID 的 Authority durable fence。

Proof 包含版本、Auth cluster/node、epoch、incarnation 和 callback 开始时的 native
applied sequence。它说明本进程在完整 callback 内持有原 mutation/Apply barrier，排空此前本地 mutation 与 Apply；
它仍只是本地证明；Authority 的 quorum barrier、term-bound proposal 和 registered native
watermark 校验仍是分布式 fence 的唯一确认边界。proof 不覆盖其他 Auth/Meta 成员、
旧 writer 的外部网络隔离、跨物理机、宿主掉电或 target service start。

`authority.migration.clear|status` 不依赖 Auth quiesce callback，因 fence 后服务可能
已经退休。已有 migration RPC 的 admin reauthentication 和 physical/meta/client
权限隔离保持不变。仅在 proposal 前因本地所有权争用拒绝时，本次不会安装 fence；
其他失败、回包丢失或后续证据错误不能排除已经持久化的 fence。
本地 mutex 不提供跨节点一致性或 TTL。后续争用语义见
[迁移锁序修复](authority-migration-quiesce-lock-order-20261204.md)。
