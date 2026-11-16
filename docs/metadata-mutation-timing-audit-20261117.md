# 命名修改的预热与计时路径核对（2026-11-17）

**最新两轮命名修改对照已经使用相同的相对路径；GOGC 对照在计时前还完成了两边相同的全量预遍历。**
因此不能仅凭重挂就认定计时开始仍是“FUSE 冷、XFS 热”，并据此解释结果。
这里核对已保存的源码、命令和计数，没有重新运行性能负载，也不改变此前候选拒绝或未达到 XFS 的结论。
原始报告、历史 JSON 和测量值保留；本页修正的是缓存限制的时间范围。

## 计时前的实际顺序

[GOGC 对照](metadata-gogc-screen-20261117.md)每个样本都先准备数据并保存 seed 清单。
FUSE 普通关闭后重新挂载 measure 代，XFS 保持挂载；随后两边均执行同一份
before-manifest，递归 `scandir` 并逐成员 `lstat`，再采集 before 计数，最后启动 helper。
所以重挂瞬间的缓存状态不能外推到 helper API 时钟开始时。

108 个正式样本的 before 清单均符合预期；72 个 FUSE 样本的 measure
`start_stats→before.stats` 相邻计数窗按动作得到下表。该窗口含预遍历及周边观察，
不是仅含遍历的精确窗口。两个 GOGC 标签、P1/P16 及各六轮均一致。

| 动作 | before 清单行数 | 已有计时目标文件 | LOOKUP | GETATTR | OPENDIR | READDIR | READDIRPLUS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CREATE | 5 | 0 | 0 | 3 | 3 | 0 | 6 |
| UNLINK | 100,005 | 100,000 | 0 | 3 | 3 | 0 | 4,172 |
| RENAME | 100,005 | 100,000 | 0 | 3 | 3 | 0 | 4,172 |

五条基础记录为根、entries、guard 和 guard 的两个硬链接成员。CREATE 预遍历的是
空 entries；UNLINK/RENAME 则访问全部 100k 个既有 `f%08d` 文件。它没有提前探测
未来的 `new%08d` 或 `r%08d` 名字，不能称为预热未来负 dentry 或重放计时动作。

这支持“相同的完整预遍历协议”。没有全局 drop cache、物理 I/O/cache-miss 测量
或逐 inode 命中跟踪，仍不能声称物理冷态等价、全部缓存全程驻留或逐请求归因。
计时中的修改继续执行属性版本围栏与失效，出现 GETATTR 不等于计时开始全面冷缓存；
相邻计数窗也不是精确 API 时钟，不能把其全部请求归到父目录。

## 相对路径与时钟范围

GOGC 正式 180 次 helper 调用（108 次计时、72 次 prepare）、独立 smoke 的 30 次，
以及[通知帧正式筛选](metadata-fuse-notify-frame-screen-20261116.md)的 180 次调用，
均显式使用各自 entries 为进程工作目录，并传 `-root .`。helper 不将 root 转为绝对路径；
计时内实际名字同为 `new%08d` 的 11 字节或 `f%08d`/`r%08d` 的 9 字节。

两系统工作目录的绝对深度不同，但进入工作目录位于 helper API 时钟之前。
API 时钟包含 worker 启动、名字格式化与拼接、逐项时钟和 worker 内延迟追加；
helper 进程启动、chdir、计时结束后的延迟合并/排序不在其中。外层命令耗时则包含
进程启动等额外工作，不能替代 API 耗时。这里使用 CWD 相对路径，没有显式 parent FD。

[完整预热查询对照](metadata-warm-matched-xfs-validation-20261116.md)的相对路径结果
仅覆盖查询与遍历；上述两轮各 108 个 mutation 样本已另行覆盖 CREATE/UNLINK/RENAME。
[历史 Green Tea 对照](metadata-greentea-validation-20261116.md)使用绝对 root，
属于当时两份 GC 构建之间的对照，不与这里的相对路径速率混算。

## 证据与变更范围

源码行、输入 SHA、逐样本计数和实际 argv/CWD 的独立核对由
[机器记录](metadata-mutation-timing-audit-20261117.json)索引。读取的是已完成的正式
报告和冻结源码，没有重跑正式 analyzer、重新挂载或加载内核模块；本步只修正文档。
