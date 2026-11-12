# 删除类型门禁与单次 RPC 验证

已实现[原子删除类型校验](metadata-typed-unlink.md)。真实签名 net/http + WebSocket
测试确认，从 FUSE Node 回调执行 unlink/rmdir 只需一次删除 RPC，省掉外层 Lookup。
这一步没有吞吐或达到 XFS 的结论；真实挂载性能另行测量。
精确命令、源码与日志 SHA 见[配对 JSON](metadata-typed-unlink-validation-20261113.json)。

三种元数据引擎覆盖全部七种 inode 类型、Any/文件/目录约束、unknown 参数、
retained orphan、别名和原卷重开。错误类型不改变名字、时间顺序、change cursor
或持久状态；先读到旧类型、再通过真实 Exchange 将目标换成另一种类型后，最终事务仍拒绝。
core 另覆盖受阻后台任务前拒绝、三引擎 pending history journal 不提前 checkpoint、
普通/staging 的文件与目录 owner。服务端拒绝错误类型时不关闭零引用文件或撤销
direct lease；打开后删名仍可读写，最后 close 回收，认证 namespace 不能由请求覆盖。

新增 FUSE/网络测试的普通与 race 均通过。两个外部变异分别恢复 Node 的多余 Lookup、
移除 server 早期类型检查，真实触发“两次 RPC”和提前 CloseLocal/lease 错误的断言失败，
不是编译失败。独立跨层审查 18 项通过。

最终工作树的 752 份 Go/module 源文件在验证期间完全相同：全仓 test、vet、纯 Go
trimpath build、相关七包 race 通过。真实内核八组覆盖硬链接、打开后删除、目录替换、
seek、独占缓存晚回复和目录/mmap、权限、时间与 renameat2；普通/race 各 70 个
通过测试事件、零跳过。此处保存验证工作树构建身份，未安装到 `/cpfs`。

第一轮挂载 race 曾在 Pebble/AUTO 目录移动后的只读 `unix.Stat` 校验返回 EINTR，
原失败日志保留，没有数据竞争报告。修正仅为两处只读父 inode 探针增加最多八次
EINTR 尝试并记录每次中断，其他错误立即失败，不自动重放修改。最终两组挂载
复验均通过，实际没有触发该重试。另修正新增排队删除测试的失败 cleanup：先释放锁、
取消并 join，再关闭数据库；未 join/关闭失败保留自有路径，不与活 goroutine 清理冲突。

最终前后 FUSE 挂载行相同。没有重跑完整上游 xfstests，也没有部署 schema7 程序到
现有 schema6 生产卷。普通删除接受、异步持久化、fsync、owner/raw pin 与历史先行
事务的原有边界保持；减少 RPC 不改变服务端整卷角色和 namespace 门禁。
