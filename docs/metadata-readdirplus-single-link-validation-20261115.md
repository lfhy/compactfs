# READDIRPLUS 单链接 inode 登记快路径（2026-11-15）

本步利用 READDIRPLUS 内部一次权威 `Lookup` 返回的 `Nlink==1`：只有普通文件
且确认只有一个目录项时，bridge 保留父子 dentry 检查、NodeID、lookup 引用和
FORGET 记账，但跳过首次 identity stable-attribute map 的查找和写入。后续普通
LOOKUP、硬链接、重复目录项和 `Nlink>1` 仍走完整 identity 路径；目录和特殊文件
不使用该条件。这样不会把缓存 inode 变成永久对象，也不改变属性租约或同步边界。

真实对照使用同一 `/data1/cpfs-known-parent-bench-20261115/baseline-volume` 的
`flat-100k`，每次 fresh 挂载，raw、4 MiB、local worker、metadata backup 关闭、
kernel metadata cache 关闭，单并发、100,000 项、base/candidate 交错 8 对，所有
样本 `errors=0` 且返回完整唯一目录。基线二进制为
`f12493662e52392ce0f091f41c9b4186f8764fc80d93867c681caf7d5386858d`，候选为
`75bae0f5f781c951f0b5a8d566ac9b4ac7b28e4ebee72a28b738e22dae98c6ce`。

| 操作 | 基线中位数（项/s） | 候选中位数（项/s） | 变化 |
| --- | ---: | ---: | ---: |
| `readdir` | 242,953 | 258,212 | **+6.28%** |
| `readdir-stat` | 322,898 | 322,129 | **−0.24%** |

候选还通过纯 Go FUSE/core/meta 测试、vendored go-fuse 测试和对应 race 测试；
`COMPACTFS_TEST_FUSE=1` 下 bbolt/Pebble 的硬链接、目录无缺口、打开删除/替换
回归通过。硬链接夹具现在先枚举只含单链接文件的目录，再创建 alias，验证单链接
登记路径随后能由普通 Link 路径发布 stable identity；错误 Lookup 仍走原负回复分支。

这个优化只改善不随后逐项 `stat` 的目录扫描，`readdir-stat` 没有提升；同机 XFS
仍明显更快，整体 XFS 目标没有完成。若未来 Access 返回的 `Nlink` 不是权威当前值，
该条件必须关闭；不得把它扩展到硬链接或未知类型来换取吞吐。
