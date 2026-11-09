# clusterdata：分布式对象数据面

继承[根约定](../../AGENTS.md)和 [fs 指南](../AGENTS.md)。

- 只负责不可变对象的 HTTP PUT/GET、签名 HEAD 写入预探测、XXH3-128 校验、多入口读取与有界转发，不拥有 namespace、布局或元数据提交。
- Server 必须显式配置 Authorize，底层要求 ImmutablePutter；body 收齐、长度和摘要核验后才发布。descriptor 持久化后才返回 receipt；已存在表示必须重验，不用覆盖写回退。
- 校验后的 staging inode 不再写入；有 FileImporter 时优先持久原子导入，跨盘/不支持时回退 ImmutablePutter。导入后也保留 staging FD 到 handler 完成，再关闭/删除；后端共享 inode 仍有效。
- 输入 reader 仍归调用方，Put 返回前消费。Get 返回完整验证后的字节；临时文件和后端 reader 由本层关闭，错误/取消释放槽位与文件。最大对象、并发请求和响应 header 有明确上限。
- 内/外地址属于同一 Node；GET 竞速在合法响应头处选流并关闭败方，验证失败再有界重试。PUT 只选一个地址，不对结果未知的写隐式竞争/换入口。
- Client.Probe 最多竞速两个已批准入口，HEAD 使用 Write grant 并验证完整 transfer 回显与签名响应；首个合法结果胜出后取消并等待败方。Data HEAD 不访问对象后端、不生成 staging、receipt 或写入计数；PUT 仍只执行一次。只读 grant 不得用于写入预探测。
- Forwarder 只按已批准 nodeID 解析目标，有界流式转发，不接收用户给定 URL；转发完成不是文件提交成功。
- 明文与 XXH3 面向可信存储网络，不提供密码学数据保密或防篡改；认证由注入回调和上层 STS 协议负责。
- Descriptor v1 必须是空 NamespaceID，保持既有 JSON/ObjectID；非空 NamespaceID 使用 v2，纳入描述、对象 ID、精确响应和 durable receipt 签名。禁止将 v1 加 scope 或 v2 去 scope 后重新哈希冒充合法格式。Data 不做 namespace ACL，注入的授权检查必须同时核对票据与 descriptor 的 namespace。

验证：`CGO_ENABLED=0 GOWORK=off go test ./fs/clusterdata`，并追加相同包 race；用 Local 后端覆盖持久恢复、截断/损坏、取消和双入口失败回退。
