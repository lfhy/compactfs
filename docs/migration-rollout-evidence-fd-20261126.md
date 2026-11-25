# Migration rollout evidence stable-fd binding (2026-11-26)

`MigrationRollout.validateEvidenceFiles` 在 Linux 现在用 `O_NOFOLLOW` 打开每个
Meta/Auth/native evidence 的最终路径组件，并从已打开的 fd 读取有界内容。打开后复核
regular 类型、非空、`migrationRolloutMaxBytes` 上限和读取前后尺寸；路径被替换时 fd
仍指向原 inode，不能把替换文件的字节带入 proof。最终仍由 proof 中的 SHA-256 绑定
读取内容。

`TestMigrationEvidenceReaderRejectsSymlink` 使用真实 Linux symlink 负控；普通/race
cluster 测试、全仓 test/vet/build 已复跑。非 Linux 继续保持 lstat 前置检查以便构建，
但不宣称 descriptor-level no-follow 语义。

这只收紧本机证据文件的路径和读取竞态。它不验证 evidence 内容是否真的描述 Meta/Auth
quiesce、旧 writer fence 或 native drain，也不提供跨物理机、WAL/native 转换、跨目录
原子性或掉电资格。
