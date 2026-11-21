# fs：上游 inode 与 Node bridge

继承[根约定](../../../AGENTS.md)与[依赖补丁指南](../AGENTS.md)。本目录维护公开 go-fuse 的 inode、child、identity table、lookup 引用和 Node/raw bridge；compactfs 的 core、元数据资格和缓存策略留在 `export/fuse`，不能导入业务包。

- `Inode.NodeID()` 只读取 `initInode` 发布前写入、此后不变的 FUSE 协议 nodeId；不能将 `StableAttr.Ino` 当作该协议号。getter 不增加 lookup 引用、不 pin identity registration、不延迟 FORGET，也不证明内核仍登记此 ID。通知 ENOENT 等处理属于调用方原有协议规则。
- source/target Node 指针只在当前调用中强引用；不能因持有 Go 指针而绕过 identity table、lookup 计数或注册检查。已有 child、KnownUnique 和批量登记继续按父指南复核 dentry/identity 并维护准确引用。
- 标准 bridge 的 Rename 先调用 Node 回调，成功后再执行 `MvChild` 或 `ExchangeChild`。Node 返回不等于 bridge 的名字映射已经完成；使用该边界的适配器必须在外层覆盖整个 raw 调用。GETATTR 按 inode 的属性域与 Lookup/PLUS 的名字/属性回复域由适配器分别拥有，不能把业务 epoch 或 namespace 修改移入这里。
- 只有实际组装者知道自己的标准 `NewNodeFS` 会把 Rename 派发到何处；可选接口可能被 wrapper 嵌入继承，不能作为回调所有权的证明。自定义 raw wrapper 的资格、缺失接口和失败回退由适配器处理，不在 bridge 中添加 compactfs 角色判断。
- 本次 getter 不改变 FUSE wire、请求/取消/通知处理、锁顺序、超时、引用回收或挂载选项。默认 `/dev/fuse` 与可选 cpfs 兼容 transport 仍由原组装与 `fuse/` 设备层选择。

验证：从仓库根运行 `CGO_ENABLED=0 GOWORK=off go test ./export/fuse`，涉及并发/生命周期追加 `CGO_ENABLED=1 GOWORK=off go test -race ./export/fuse`；依赖源码修改还需根全量 test/vet/build 和真实 FUSE 资格。三引擎窄路径的 raw 校验后晚 wire 正负控、提交前快照与通知错误见[RENAME 属性域验证](../../../docs/metadata-rename-getattr-scope-validation-20261117.md)。mock、wrapper generic 路径、其他内核 transport 或未运行用例必须分别记录，不作为吞吐证明。

- `FileWriteWithFlags` 将已解析的 WRITE fd flags 转交给可选 file 回调。既有 NodeWriter/NodeWritever 优先；未接管时沿原 FILE/向量回退。桥不解释 O_APPEND、不建立新的句柄或状态。实际负控/正控见[远端 FUSE 追加验证](../../../docs/multiwriter-fuse-append-validation.md)。
