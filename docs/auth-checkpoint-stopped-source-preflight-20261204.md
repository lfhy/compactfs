# Auth stopped-source checkpoint preflight（2026-12-04）

新增 `fs/cluster/auth.ValidateCheckpointAgainstStoppedSource`。它先严格验证 authenticated `MigrationSourceCapture` 的 canonical bytes、Auth 服务标识、稳定 `DomainApplied["auth"]` 和 source manifest cut，再以 exact signing generation 只读打开停止后的源 DB 与新 checkpoint。两者的 sequence 和 `ReplicationDigest` 必须完全相等，并且等于 capture 的 Auth native watermark；source 在 capture 后推进、checkpoint 被替换、代数不匹配或 capture 不是 Auth 都 fail closed。API 不写文件、不获取锁、不证明进程已经停止，也不授予分布式 fence 或 target serving 权限。

真实 `TestAuthMigrationSourceCheckpointProcesses` 已把三 Auth product 的 fresh native fence→Stop/Wait→逐源检查接到该 API：普通 `CGO_ENABLED=0 GOWORK=off` 1.893s，日志 SHA-256 `953ddfde06b68b68a38177122dcdb6236e18cf4c416d7d60a9b439cb542516d1`；race `CGO_ENABLED=1 GOWORK=off` 6.718s，日志 SHA-256 `4b76ce08a39fa9fa9f3ae9a27683dfa74fe19b96a89c3363cd0c736206f23afe`。工件根均为 `/srv/compactfs-xfs/disk4`。普通 exact-generation/未绑定 capture 负例单测通过。

这是同宿主三进程的本地 artifact 一致性证据。外部 operator 仍必须独立认证原 cut、完成 fence、停止并等待所有 mutable owners；该 preflight 不能外推跨物理机、掉电或正式性能资格。
