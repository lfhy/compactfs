# clustermeta：统一 authority 日志与手动 fencing

继承 [fs 指南](../AGENTS.md)和[根约定](../../AGENTS.md)。

- namespace 和 placement 使用同一个 Authority 的严格有序提交 gate 与 WAL；不能各自复制后冒充一致前缀。
- PREPARE 仅持久化，不对客户端暴露。持久 COMMIT 决定不能因超时、取消或 ACK 丢失而回滚；不确定期间关闭客户端读写，恢复对齐后才能重新激活。
- PREPARE/COMMIT 的响应必须证明相同 head hash 和已持久/应用水位；RPC 成功本身不构成证明。复制调用有内部 timeout。全局序号跨 domain 和 abort 递增，各域 marker 允许跳号，全局连续性由 Authority 验证。
- ApplyFunc 必须把 seq marker 和确定 payload 的修改在目标数据库同一事务中持久化；不得重跑依赖当前状态的原始业务 callback。调用者拥有目标数据库，Authority 拥有自身 bbolt 日志与复制状态。
- follower 只提供复制 RPC；不自动服务客户端或自动提升。手动提升必须实际执行外部 fencing 命令数组、持久审核记录并提升 epoch/incarnation；Data 门禁全部持久确认后才可 Activate。两副本确认不自动降级。
- ViewBarrier/Quiesce 覆盖三个镜像的一致捕获；Export 在持有屏障时使用，不重复加 gate。离线恢复拒覆盖，使用新 incarnation 和更高 epoch，默认不可服务。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clustermeta ./fs/meta`；取消、分区、崩溃、重复及坏序号追加相关 race。

- FailoverController持久记录监测/fence/provision/恢复阶段；真实fencer与provisioner共享TransitionID，崩溃重试不得换ID。Auth HA可复用独立auth域WAL，但须在Activate前核对typed身份状态digest，Auth领导代数与Meta/Data签票代数分离。自动监督进程仅拥有自己的child，Linux以Pdeathsig避免孤儿Meta继续持锁。
