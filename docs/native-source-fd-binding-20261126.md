# Native migration source FD binding

`cmd/cluster/native_migration.go` 的 native source 规划、预检和复制现在共用稳定 regular-file opener。Linux 使用
`O_NOFOLLOW|O_NONBLOCK` 打开最终组件，并在同一 fd 上读取/哈希；非 Linux 保留最终组件 `Lstat` 拒绝与打开后
`Stat` 复核。hash 和 copy 完成后再次检查 fd 尺寸，copy 还要求源 mode/size 与 manifest 一致。

这消除了 `Lstat`/`Open` 或 hash/copy 间最终路径替换把未检查文件带入 native bundle 的本机窗口；manifest 的
SHA-256、mode、size、staging、fsync、rename 和 destination verification 语义保持不变。它仍不转换 WAL/native
格式，不提供跨目录事务、operator drain/fence、跨物理机网络或掉电恢复证据。

验证覆盖既有 native plan/execute/rollback、源 symlink/traversal 负控、Linux race，以及 Darwin `!linux` 编译。
