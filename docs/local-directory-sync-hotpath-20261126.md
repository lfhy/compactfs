# Local backend directory-sync hot path (2026-11-26)

`fs/backend/Local` 在对象已完成文件 `Sync`、link/rename 后，现按对象目录维护
一个 generation barrier。多个请求只有在它们的目录发布进入同一代之前才共用一次
`SyncDir`；已经开始的目录同步期间到达的请求进入下一代，避免把尚未被该系统调用
覆盖的目录项当成 durable。目录同步失败会唤醒这一代的等待者并返回同一错误，后续
调用重新执行同步。跨 `Local` 实例或跨进程仍各自执行目录同步，不增加分布式假设。

文件临时对象的 `tmp.Sync`、`ImportFile` 的 source `Sync`、原子 link/rename、
`ErrExists`、对象内容校验、RF3 receipt、quorum 与 fencing 边界没有改变。目录同步
协调只保护同一进程的本地 syscall 数量，不能把等待中的 link 当成确认。

单独的 32 个并发 `PutImmutable`（同一 disk4 临时目录、同一对象目录、7 字节对象）
在本机 `strace -f -e fsync,fdatasync -c` 观察到当前实现 3 次为 49 次 fsync；在
同一源码和 workload 下的父提交实现为 75、77、77 次。该 syscall A/B 只说明目录
屏障合并的局部效果，不是 Data/RF3/端到端性能资格。新增单元测试覆盖已捕获代、
同步期间下一代以及失败后重试。
