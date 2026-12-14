# data：分布式对象数据面

继承[集群层约定](../AGENTS.md)、[存储层约定](../../AGENTS.md)和[根约定](../../../AGENTS.md)。

2026-12-15 可选本地 transform：`ServerConfig.Transform` 与 `Operation=data:transform` 允许 Data 节点从本地不可变 raw 对象编码目标 descriptor；descriptor intent、inventory protection、immutable payload、receipt 和响应签名顺序与 PUT 保持一致。旧节点、源缺失、不同副本组或 codec 输出不匹配由 Placement 回退原始 PUT；不覆盖 raw、不改卷格式或前台确认边界。生产 `runData` 使用内置 CPU codec，并注册 `data:transform` 能力；仅验证 `fs/cluster/data` 受影响 transform 测试及 race，不重复无关矩阵。

2026-12-09 `ServerConfig.AdmissionWait`（默认2s，0..30s）与 `AdmissionQueue`（默认4096，1..65536）把 Data 的非阻塞槽检查改为有界 FIFO 等待；`ForwardConfig` 同名字段复用 `acquireAdmission`。槽满时请求先排入有界 waiter 队列并等待空闲槽，超时/队列满仍返回确定 `ErrBusy`，且 refusal 仍在读 body、取对象锁、创建 staging 之前，因此 `IsCapacityBusy` 的重发证明不变。生产默认16槽下 whole-file K=8 从8 writer即失败变为8/32 writer均PASS（32 writer off 260.1/271.6/284.7 files/s，重复运行；v4无吞吐/尾延迟收益声明）。测试 `TestServerAdmissionWaitsForBoundedSlot`/`QueueIsBounded`/`TimesOutWithPreAdmissionBusy` `-count=3` 0.948s、focused race 1.371s。无 wire/卷格式/Sync/RF3/Lease变化；跨机、掉电、24h、正式性能仍 OPEN。见[记录](../../../docs/data-admission-queue-20261209.md)。

2026-12-08 `IsCapacityBusy` identifies only the definite pre-admission refusal: HTTP 503 whose message is exactly `ErrBusy`. The server emits it after authorization but before reading the body, taking the object lock or touching staging, so callers may safely re-send the identical immutable transfer. Other 503s (authority gate unavailable) and all other errors are not classified as retryable. See [record](../../../docs/writepath-capacity-busy-retry-20261208.md).

2026-12-05 `RequestTransfer` caches only the decoded transfer with its exact encoded header in the current request context; changed/malformed headers always reparse. This removes the second decode in the response-scope path while preserving request serialization, descriptor-first publication and all Sync/RF3 receipt boundaries. Fixed micro: 6.15--6.93us/19 allocs parse to 89.1ns/0 alloc cache hit; PUT profiling remains synchronization-dominated. See [record](../../../docs/data-request-transfer-cache-20261205.md).

2026-11-26 `MaintenancePath` 的 inventory catalog 通过有界本地队列把并发
`recordInventory` 合并到一次 bbolt Update；每个调用仍等待事务完成才允许 receipt，
descriptor-first、payload fsync、RF3 receipt、quorum 与 fencing 边界不变。队列只在
单个 Data 进程内合并 catalog syscall，`Server.Close` 先排空队列再关闭 bbolt；详见
[inventory group commit](../../../docs/data-inventory-group-commit-20261126.md)。
单条更新在队列为空时不等待 1 ms 合并窗口，直接进入同一次同步 bbolt 事务；队列已有
第二条时仍保留窗口。该快路径只去掉无并发可合并时的固定延迟，不改变 receipt 前必须
完成事务的确认边界，见 [singleton fast path](../../../docs/data-inventory-singleton-fastpath-20261126.md)。

`6b5fe12` 已在 disk4 隔离根完成 33-stage 真实 Gateway/Auth/三 Meta/三 RF3 Data smoke，
`success=true`、0 failures、owned cleanup 清零；该记录仍只绑定同宿主 loopback 正确性/无回归。
见 [smoke 记录](../../../docs/multiwriter-inventory-group-smoke-20261126.md)。

2026-11-26 Data PUT/GET、Forwarder 响应和 `RegisterObject` 校验复用进程内
64 KiB scratch buffer pool，避免每次 `io.CopyBuffer` 分配；pool 不携带对象引用或请求状态（backing
array 可能暂存上次复制的字节），
不改变 descriptor、fsync、receipt、quorum、fencing 和取消边界。受控同机样本见
[transfer buffer pool](../../../docs/data-transfer-buffer-pool-20261126.md)，不能外推为 RF3 或跨机吞吐资格。

同一提交的 product HashiCorp netns/veth gate 也复跑通过（13.766s），确认 Data 变更未破坏多数派、少数派拒写、
替代选主或追赶；证据仍只限同宿主 Linux。

- 只负责不可变对象的 HTTP PUT/GET、签名 HEAD 写入预探测、XXH3-128 校验、多入口读取与有界转发，不拥有 namespace、布局或元数据提交。
- Server 必须显式配置 Authorize，底层要求 ImmutablePutter；body 收齐、长度和摘要核验后先持久精确 descriptor intent，再发布 payload。两者及启用时的 inventory catalog 全持久后才返回 receipt；descriptor-first 使未来崩溃残留仍可精确授权 GC。已存在表示必须重验，不用覆盖写回退。
- 普通 PUT 的首次 inventory 写入必须在 payload 前完成；payload 成功后的第二次 writable inventory 提交只在首条 `ProtectedUntil` 已不足 `min(ProtectionTTL, RequestTimeout)` 时执行，否则默认 10m/2m 配置只保留首条同步提交。`DurableAt` 始终保留首次值，短 TTL/慢发布仍回到续保护路径；不得改成 payload-first、先返回 receipt 或无条件删除保护。真实 Local/bbolt 回归与提交计数见[候选记录](../../../docs/multiwriter-data-put-inventory-candidate.md)。
- 校验后的 staging inode 不再写入；有 FileImporter 时优先持久原子导入，跨盘/不支持时回退 ImmutablePutter。导入后也保留 staging FD 到 handler 完成，再关闭/删除；后端共享 inode 仍有效。
- 输入 reader 仍归调用方，Put 返回前消费。Get 返回完整验证后的字节；临时文件和后端 reader 由本层关闭，错误/取消释放槽位与文件。最大对象、并发请求和响应 header 有明确上限。
- 内/外地址属于同一 Node；GET 竞速在合法响应头处选流并关闭败方，验证失败再有界重试。PUT 只选一个地址，不对结果未知的写隐式竞争/换入口。
- `Client.Get` 对单一已验证 endpoint 走同步直通路径，跳过候选 channel、worker goroutine、WaitGroup 和取消 fan-out；它仍经过同一 `open` 响应头校验、完整读回、XXH3 校验、body Close 和 slot 释放。双 endpoint 继续使用竞速与损坏响应的顺序重试，不能把单入口快路径扩展成未验证的 fallback。
- Client.Probe 最多竞速两个已批准入口，HEAD 使用 Write grant 并验证完整 transfer 回显与签名响应；首个合法结果胜出后取消并等待败方。Data HEAD 不访问对象后端、不生成 staging、receipt 或写入计数；PUT 仍只执行一次。只读 grant 不得用于写入预探测。
- Forwarder 只按已批准 nodeID 解析目标，有界流式转发，不接收用户给定 URL；转发完成不是文件提交成功。
- 授权拒绝对外仍是通用 HTTP 403，但注入的 `Authorize` 返回带 code 的 `cluster.RPCError` 时，Server 与 Forwarder 在读取 body/转发前通过 `X-Cpfs-Authorization-Code` 暴露同一机器码。Client 用 `HTTPStatusError` 保留 status/code，`IsAuthenticationFailure` 只认 403 + `unauthenticated`；网络错误、503、无码 403 和普通权限拒绝不能被当作票据过期而重放 PUT。
- 明文与 XXH3 面向可信存储网络，不提供密码学数据保密或防篡改；认证由注入回调和上层 STS 协议负责。
- Descriptor v1 必须是空 NamespaceID，保持既有 JSON/ObjectID；非空 NamespaceID 使用 v2，纳入描述、对象 ID、精确响应和 durable receipt 签名。禁止将 v1 加 scope 或 v2 去 scope 后重新哈希冒充合法格式。Data 不做 namespace ACL，注入的授权检查必须同时核对票据与 descriptor 的 namespace。
- MaintenancePath 非空启用独占持久 bbolt catalog，必须提供 SignResponse 和 Guard；调用方停止 HTTP handlers 后再 Server.Close，Backend 仍借用。启动对 Local descriptor 目录使用 ReadDir 批次回填，内存有界；非 Local 旧对象由调用方有界遍历并 RegisterObject，未导入对象不冒充已覆盖。旧版本缺 descriptor 的原始 orphan 不猜格式、不自动删除。
- 内部 data:inventory/data:stat/data:delete 是独立精确 operation grant，不能用 read/write token代替。inventory 请求摘要纳入伪对象签票，分页 JSON 的摘要、长度和目标身份通过已有 ResponseProof 验签；delete condition 的 mark epoch/cutoff 绑定 upload/attempt 签名范围。物理 incarnation 不匹配立即拒绝。
- delete 必须匹配持久 mark epoch、精确 descriptor、最小年龄以及未过期保护租约；PUT 与 delete 共用对象锁，PUT 对已存在对象也续保护。Guard 跨最终验票、unlink 和 catalog 提交，与 authority/revocation 更新互斥；只检查一次 Authority 快照不能替代它。ProtectionTTL/MinGCAge 默认十分钟，必须覆盖上层 publication lease。descriptor-only 或删除中断残留可按同一精确意图重试清理，不能借重试覆盖实体。
- 普通 PUT/GET/HEAD 与维护接口统一在外层取得 Guard，覆盖对象锁排队、body、持久提交、receipt/response 签名、响应写入和 Flush；先代数门禁、再撤销门禁、再对象锁，内部不得递归取得 Guard。撤销或代数更新的 ACK 必须等待已准入请求完成。
- RequestTimeout 默认两分钟，CLI/TOML 可调整；上下文取消和期限同时设置真实 HTTP 读写 deadline，打断慢 body/阻塞响应并释放门禁。handler 清理必须先停止并等待 deadline 回调，再清除 keepalive deadline；未准入的超时请求中断连接，不能隐式返回 200。后端及注入回调仍须遵守 context，调用方停止并等待全部 handler 后再 Close。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/data`，并追加相同包 race；用 Local 后端覆盖持久恢复、截断/损坏、取消和双入口失败回退。门禁改动追加真实 TCP 慢 PUT、阻塞 GET、对象锁排队、签名与 Flush 的撤销 ACK 边界回归。
