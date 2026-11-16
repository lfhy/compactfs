# FUSE 通知状态热路径筛选（2026-11-16）

这一步只优化 go-fuse 的内核通知构造。`newNotifyRequest` 原来在每次通知中创建一个临时 `map[uint32]Status`；现在使用等价的 `switch` 返回协议状态。通知 opcode、`InodeNotify` 的同步 `writev`、错误传播、属性 fence 和关闭顺序都没有改变。

验证使用 `/data1` 同盘、同一 compactfs 二进制配置（native metadata、raw codec、writeback=false、kernel metadata cache=true），每轮新建 FUSE 挂载，在同一个空目录执行 20,000 次单线程 `open(O_CREAT|O_EXCL)`、close；每个样本包含 helper 外层 wall time。主线与候选交替启动各 6 轮，候选样本中位数为 1,469.338 ms（13,611.6 ops/s），主线为 1,500.487 ms（13,329.0 ops/s），约提升 2.1%。短 5,000 次配对的方向相同，但方差更大；原始结果保存在 `/data1/compactfs-notify-switch-long/results.json`，SHA-256 为 `1b006ff9933e24981933906f3e4b3a67b7fd25f9324c6373e17db166451ce31a`。

这不是 XFS 达标证据。此前真实请求链和 CPU profile 表明主要时间仍在 `/dev/fuse` 的读写与 go-fuse 请求调度；本筛选只减少通知构造的分配，不能消除 FUSE 往返。通知请求池化在独立新挂载配对中回退，未采用。

验证范围：纯 Go 单元测试、`go vet`、构建、相关 FUSE 挂载回归及 race 测试；不得删除 concrete-core CREATE 的 parent `InodeNotify` fence，也不得把通知异步化。
