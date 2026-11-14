# cluster：远程压缩与调度

继承[根约定](../../AGENTS.md)及 [codec 指南](../AGENTS.md)。

- 只依赖 codec 和通用算法库，不导入 fs；Registry、STS 和 HMAC 由显式回调组装。
- 每个 Job 固定目标 node/incarnation、request ID、operation、算法和原文长度/XXH3。授权必须覆盖整个 Job；响应 proof 覆盖整个 Result，不能仅认证 body 摘要。
- HTTP body 是有界二进制 chunk。队列先接纳再读取 body，超限拒绝；取消必须释放队列、连接和编码资源。复用现有 CPU、FPGA 或 worker Codec，不改变宿主 GOMAXPROCS。
- 调度包含队列、编码和网络估计成本，未知网络使用可配置默认估计。一次只向一个远程节点提交；失败/超时在调用方 context 有效时回退相同 CPU wire 算法。
- 远程返回先校验完整 encoded 长度/XXH3，再用本地 CPU 解码并核对 raw 长度/XXH3，全部成功后才写调用方 dst。无压缩收益返回原文 raw；本层不发布对象或元数据。
- Decode 仍由本地对应 wire 解码器提供；chunk 按既存 Ref.Codec 选择历史解码器，不猜测格式。
- Forwarder 仅接受注册节点的逻辑路径，不追随上游重定向；取消须关闭真实上游请求并释放 active/admission/queue 槽，转发队列独立于编码队列。

验证：`CGO_ENABLED=0 GOWORK=off go test ./codec/cluster ./codec/...`，取消/队列变更追加 race。真实 HTTP 覆盖成本选择、原文/编码损坏、超时、取消、CPU回退、worker复用及 chunk 存储；硬件测试必须拥有独占设备且不初始化用户设备。

真实进程闭环见 [cmd 回归](../../cmd/server/compress_process_test.go)，显式传入 `CPFS_COMPUTE_BINARY` 后运行 `go test ./cmd/... -run '^TestComputeRealProcessesDiscoveryProxyAndFallback$'`。它使用新目录和自有 PID，记录 Gateway 路径、Job/Result 与回退证据；压缩节点持久门禁迁移和旧 STS 拒绝由命令层验证，不把 epoch 或凭据管理放进算法包。

- Config.NamespaceID绑定每个远程Job；非默认scope采用Job v2，Job/Result proof保留完整scope，默认v1保持兼容。调用方STS必须核对Job.NamespaceID，不接受不同scope的有效签名。
- 完成统计在响应 Write/Flush 后发布，客户端读完不证明服务端计数已更新。测试断言服务端最终 Completed 前须等待 handler 完成；不再请求的夹具可显式 httptest.Server.Close，需要继续服务的夹具用 makeServerWithCompletion 的首 handler 正常返回通知。保留成功次数与 namespace/proof 的严格断言，不用 sleep 或删除计数检查消除竞争。
- 可变授权和即时撤销必须提供 ServerConfig.Guard，将 Authorize、排队、body读取、编码、签名和响应 Write/Flush 同置于准入读锁；更新取得独占门禁并等待已有响应发布后才 ACK。Guard 不得重复取得 Authorize/SignResponse 内使用的 operations 锁。网络读写由请求 context 和 Timeout 设置 deadline，取消回调先退出再清除 deadline；HTTP 仍拥有 body/连接，raw/encoded 缓冲和队列槽在 Guard 返回前按原顺序释放。响应发布不等于远端用户已经消费 TCP 缓冲中的字节。
- 排队与活跃请求的取消回归使用真实 HTTP、独立客户端 context 和测试 wrapper 可显式取消的独立服务端 context：保持活跃编码 gate；先取消排队客户端并确认 Do 返回 context.Canceled，再取消对应服务端 context 并等 handler 返回；活跃请求同样先确认客户端取消结果，再取消服务端并等 handler 返回及撤销/epoch ACK。显式服务端取消若先行，其错误响应可能先于客户端 transport 观察取消，不能用两端同时取消保证客户端结果。该回归验证服务端已观察取消后的队列与 Guard 生命周期，不保证客户端断连传播时延；未读 HTTP/1 body 可能推迟断连检测，客户端取消或 Do 返回不证明服务端已观察取消。必须保留零发布、队列/活跃槽释放、编码仅调用一次及更新后旧凭据拒绝的断言，不以固定延迟猜测取消完成。取得的服务端 CancelFunc 必须 defer 释放；ACK 未被主测试消费时，后注册的 cleanup 先取消两端并有界等待 ACK，再让 HTTP fixture 和临时目录清理，失败不得留下并行 gate 发布写入。
