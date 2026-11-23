# 条件重命名同 inode 的锁与 CAS 边界

`rename_entry` 在带 `expected` 的条件操作中，先锁住缓存的源 `sharedFile` 并 Sync，然后检查目标以执行必要的关闭。若源和目标是同一 inode、缓存对象的真实句柄数为零且链接数不大于一，旧实现把同一个对象也当作被替换目标，在持有其 `f.mu` 时再次获取同一互斥锁，整个服务状态锁也随之被无限占用。

现在只有目标 inode 与源不同时才执行独立目标的租约检查和零引用关闭；同 inode 仍经过源 lease 检查和 Sync，并调用真正的 `RenameEntryCAS` 或 `RenameEntryPathCAS`，由最终元数据事务检查源、目标及可选祖先版本。不能用前置版本检查或直接返回成功替代该事务。普通无条件同 inode no-op、NoReplace 已存在拒绝、条件 Exchange 拒绝和非条件 Exchange 的原有语义不变。没有 wire、卷格式或持久化等级变更。

## 验证

`TestRemoteConditionalSameInodeNoDeadlock` 在专用子测试进程里使用真实 HTTP/WebSocket RPC、core、Bolt 元数据与 Local backend；父进程仅在超时后结束并等待该自有子进程，避免回归把测试主进程永久卡住。以修复前 `0fadd6e` 的隔离源码运行时，同路径、零真实引用的条件重命名在 20 秒内无法返回，负控按预期失败。修复后目标测试普通模式重复 10 次、race 模式重复 3 次通过，文件服务全包普通和 race 测试通过。

测试覆盖相同路径与不同硬链接、staging 开关、两侧错误版本、事务前模拟外部版本变化导致最终 CAS 冲突及刷新后重试、活动 lease 的 `EAGAIN`、Sync 注入 EIO 后重试、NoReplace/Exchange 和关闭重开后的正文。lease、版本竞争和 Sync 失败由受控测试包装器注入；服务、元数据事务和本地后端是真实实现，但这不证明跨节点网络分区、真实掉电或完整故障矩阵。

提交前实际执行 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=4 go test -p=2 ./...`、`CGO_ENABLED=0 GOWORK=off GOMAXPROCS=1 go vet -p=1 ./...` 和 `CGO_ENABLED=0 GOWORK=off GOMAXPROCS=1 go build -trimpath -o bin/compactfs .` 均通过；全包测试多数结果来自 Go 缓存，变更包实测 6.568 秒。整仓测试在私有 mount namespace 把本次专用 disk4 测试目录 bind 到短路径，结束后卸载成功。目标全包 race 实测 21.651 秒；测试与另一 CPU 集合上运行的本机小载荷功能预检有时间重叠，不构成隔离性能测试。

文件关闭路径仍可能在持状态锁等待 `f.mu` 时忽略 context；兼容 HTTP 老写计划跨 direct lease 获取/释放后的 fencing 也须另行修复，二者不因本次修复消失。
