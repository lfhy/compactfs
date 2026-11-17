# RENAME 请求诊断

后继的 [RENAME 属性域验证](metadata-rename-getattr-scope-validation-20261117.md)独立记录实现与正式对照；以下保留诊断时的观察、失败和计划，不回填原 JSON。

这次只定位请求来源，没有修改文件系统或正式压测 helper。正式 `os.Rename` 源码 SHA 保持 `6d5b8eb3ebd2c597e295a7e30a719d8371224372f6769fae3c4d5f06faad2ed6`。V2 是独立诊断程序：省去 Go 的目标 `Lstat`，保留同样的 `syscall.Rename`、精确 `EINTR` 重试规则及 `os.LinkError`，另记 `diagnostic_rename_eintr_retries`。更换 helper 不属于文件系统优化。

## 观察与机制

Go 1.26 的 `os.Rename` 先 `Lstat(newname)`，再执行带 EINTR 重试的 rename。对应 vendor VFS 在 rename 目标解析时使用 `LOOKUP_RENAME_TARGET`，FUSE 会重新验证目标；仅延长 negative TTL 不能消除该验证。正式 20k 文件、16 目录的六轮基线观察窗口中，P1 LOOKUP 为 40,002–40,010、GETATTR 为 19,985–19,989；P16 分别为 40,019–40,046 与 99,565–99,825。

独立 V2 在全新隔离目录运行一轮：20,000 空文件、16 目录，P1/P16 各测一次 baseline 标准 FUSE 与 XFS，共四格。FUSE 使用 `324514c` 基线代码的 archive ELF，native、raw、4 MiB chunk，关闭 writeback/backup/编码缓存并开启独占 kernel metadata cache；daemon/helper 配置 CPU 8–15、`GOMAXPROCS=8`，控制器 CPU 0，整机非独占。被复制到 provenance 的候选 ELF 没有执行。

| V2 FUSE worker | LOOKUP 增量 | GETATTR 增量 | EINTR 重试 | 最终错误 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 20,010 | 19,989 | 5 | 0 |
| 16 | 20,020 | 79,740 | 10 | 0 |

两个 XFS 样本均为 0 次 EINTR 重试、0 个最终错误。四格完整成员、inode/别名、属性与时间校验均通过；FUSE 两格各经历 seed 普通关闭、同配置重挂和最终普通关闭/fresh 重挂，共六次挂载全部正常退出。XFS 仅重开路径和目录 FD，没有卸载。API 计时与后续目录 fsync 分开，152 条 fsync 记录均成功，无残留测试挂载或进程。

V2 约一次 LOOKUP/op 与“跳过 wrapper 的 Lstat、保留 rename 目标验证”的机制吻合。计数窗口是 `before.stats → after_return.stats`，包含 helper 启动/chdir 和周边观察，不能精确绑定 API 计时。P16 的 GETATTR 放大也与全局 `genericAttr` 失效使并行操作重新获取属性的机制吻合；没有逐 NodeID/path/reason trace，不能把 79,740 个请求逐一归因于父目录权限或全局 epoch，也不能据此直接给出下一项收益。

本轮只有一组诊断，没有统计性能提升结论，也不与正式六轮结果相减或拼接成 XFS 加速比。单次耗时、吞吐与 P95 仅在 JSON 保留为原始诊断字段。

## 保留的 V1 失败

V1 直接调用 syscall，没有 Go wrapper 的 EINTR 重试。原报告 `cases[0]` 的 `rename-p1-b00-base` 在 `commands[6]` 返回 15 个 `interrupted system call`，该格失败并停止，不能当作完成样本。失败报告、源 SHA、原 stdout 和位置索引均保留。

随后仅对这个隔离 fixture 普通重开，使用 readdir/lstat/stat 核验：恰好留下 15 个 `f`、19,985 个 `r`，每个原 inode 只有一个名字；固定属性、atime/mtime、guard 硬链接及预期 ctime 均通过。没有发写 API 或显式 sync，metadata/config/原失败报告字节不变；普通卸载成功，daemon 退出 0，无残留。准备阶段冻结的 SOURCE_ANALYSIS/counter-source-audit 中“raw 尚未运行”只描述当时，V1/V2 后续执行由本记录补充，未改写原件。

## 下一步范围仍是计划

可在外部候选研究只缩小 GETATTR 的 `genericAttr` 验证域：仅限 concrete local core、独占写者约束下，经权威确认的同目录单链接普通文件移向空目标，使用完整且不可变的协议 NodeID 集合；storage inode 不能代替协议 NodeID，身份不清或其他形状回退原路径。LOOKUP/READDIRPLUS 的全局 active/clock、同步 parent/source/target prefence、ownership 和 fsync 边界全部保留。

现有 prefence 维护 attr_version，不能直接删除。两个通知 write syscall 也不等于两个请求往返。候选必须覆盖旧 GETATTR 在最终 wire write 前被暂停、各受影响 inode、别名/不同协议 ID、无关 inode 租约、stripe 碰撞、scoped/generic 重叠、失败/取消、时钟饱和与 fallback，再用未改动的正式 helper 完成新的配对测量。这些是未合入计划，本诊断没有实现它。

[结构化摘要](metadata-rename-request-diagnostic-20261117.json)保存相关原始 report/source/ELF/build-record 的 SHA 与失败位置，不重复嵌入大型 manifest。已采用的 [UNLINK 发布优化](metadata-unlink-publication-validation-20261117.md)和未采用的 [RENAME 微优化筛选](metadata-rename-micro-screen-20261117.md)各自保留独立证据，不能与本诊断混为一次性能结论。
