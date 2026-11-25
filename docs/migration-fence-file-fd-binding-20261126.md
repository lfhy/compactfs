# Migration fence input FD binding

`cpfs server migration-fence fence` 现在通过与 target-state map 相同的平台读取器加载
`--fence-file`：Linux 在 `O_NOFOLLOW|O_NONBLOCK` 打开的 fd 上检查 regular、1..64 KiB，并在读取后复核尺寸；非
Linux 保留最终 symlink 的 `Lstat` 拒绝和同一 fd 的尺寸复核。严格 JSON 解码、重复 key、未知字段和尾随数据检查
仍在这一次读取的字节上执行。

这只收紧发送到 `authority.migration.fence` 前的本机文件绑定，不改变 RPC、fence 语义或服务生命周期，也不证明
operator drain、旧 writer 的跨节点 fencing、跨目录事务、跨物理机网络、WAL/native 转换或掉电恢复。

验证覆盖 canonical fence、duplicate/trailing JSON、final symlink，以及 Linux/非 Linux 编译路径；测试使用临时目录。
