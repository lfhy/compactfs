# afero：应用内文件系统适配

继承[根约定](../../AGENTS.md)与 [export 指南](../AGENTS.md)。

## 架构与开发思路

- `FS` 实现 `github.com/spf13/afero.Fs`，`File` 实现 afero.File 与 io/fs.ReadDirFile。
- `fs.go` 管理命名空间、共享 inode 和适配器生命周期，`file.go` 处理打开标志、偏移、目录游标和同步，路径与错误转换留在本层。
- 不挂 FUSE、不启动 daemon、不复制存储管线；同 inode 在一个 FS 实例中共用一个 core.File，句柄各自保存偏移。
- 普通 I/O 不持有整个 FS 的命名空间锁；共享 inode 锁协调追加、截断、属性与重命名。
- Close/Sync 按配置确认本地或 backend，FS.Close 不关闭调用方传入的引擎；调用方之后依次关闭 core、缓存、元数据和 worker。
- core 当前没有删除后仍开放的 inode 生命周期；Remove、RemoveAll 和覆盖 Rename 遇到打开目标返回 EBUSY，不能静默破坏活动句柄。
- 不模拟符号链接、atime 或宿主权限检查；这些限制、根路径语义与跨实例共享边界明确写进 README。

验证：`CGO_ENABLED=0 GOWORK=off go test ./export/afero ./fs/core ./fs/meta`，包含实际 afero helpers、io/fs fstest、并发追加、重开与同步失败；并发变化追加 race。新入口同步更新 codemap 与使用示例。
