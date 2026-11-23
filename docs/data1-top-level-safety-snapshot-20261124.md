# /data1 顶层安全快照（2026-11-24）

日期：2026-11-24（Asia/Shanghai）

## 目的

用户指出 `/data1` 需要清理。本轮只做只读安全快照，不删除、移动、复制或比较文件内容，也不遍历目录内容；
这不是删除授权。`/data1` 仍然以活动用户/AI/模型/FPGA/xfstests 数据为主，后续任何迁移都必须先按既有
no-atime 工具完成候选、完整校验和可恢复归档。

## 检测结果

- `/data1`：独立 XFS，used `2,281,070,055,424 B`，available `1,557,810,339,840 B`。
- disk1：available `2,922,293,563,392 B`；disk2：available `2,986,341,535,744 B`；disk4：available
  `3,206,629,785,600 B`。后续大型候选归档继续优先使用 disk1/disk2/disk4，不回写 `/data1`。
- 顶层元数据快照共 `424` 项：84 个真实目录、264 个普通文件、76 个符号链接。该统计来自顶层 `scandir`，不递归、
  不读取 symlink 目标；只统计各项 metadata，不能推断子树大小。
- `/proc` 只读快照显示 29 条 `/data1` 引用，属于既有的 S3 simulator、jcache writeback、xfstests、media-gateway
  和 CompactFS 元数据活动进程。该快照会随时间变化，不能围栏未来打开，也不能作为删除授权。
- 递归 `findmnt -R /data1` 只返回根挂载自身；未按进程 mount namespace 复核，不能证明其他 namespace 无 bind。

## 当前保守结论

没有新批准边界时，不处理活动引用、受保护目录、符号链接、现有 worktree、FPGA/QZ、AI/模型、xfstests、
`datanext2`、`tiered-vgpu`、CompactFS 证据或任何 UNKNOWN 项。顶层 metadata 中出现的旧测试名称（包括 cpfs/compactfs
及小 payload 文件）仅说明它们存在且年龄较旧；用户后续可指定明确边界后，逐根走 no-atime 计划、SHA/元数据校验、
恢复演练和可恢复归档。不得为了回收空间直接删除。

## 后续边界

推荐继续使用已存在的 `scripts/relocate-data1-roots.py` 作为 no-atime 候选规划器；该工具没有执行迁移的实现，
其 `--execute` 被永久拒绝。真正操作前必须扩大审批范围，检查 activity/worktree/mount/hardlink/xattr/符号链接，
并为每个确认根生成完整 SHA 和恢复证据。
