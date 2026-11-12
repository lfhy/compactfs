# 2026-11-12：当前 CPFS 与本地 XFS 元数据对照

仍有明显差距。内核缓存命中的小热点接近XFS；10万文件工作集的随机stat约慢5.9倍，纯目录遍历约慢23倍，创建、改名和删除也未追平。以下为同机、同一`/data1` NVMe/XFS上三轮中位数；产品为clean `4ee0ee34b48304b7f9fac44cf108cc48b36fc13f`，查询工具为 `e8b0c9e197ab139a85b2a5c869abdf60a9378e77`。

| 操作 | 并发 | 原生XFS | CPFS+Bbolt | CPFS+Pebble | XFS/CPFS吞吐比 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,024文件热集stat | 1 | 670,207次/s | 614,230次/s | 611,898次/s | 1.09 / 1.10 |
| 10万文件随机stat | 1 | 566,947次/s | 95,559次/s | 97,099次/s | 5.93 / 5.84 |
| 10万文件随机stat | 16 | 3,406,169次/s | 322,672次/s | 373,407次/s | 10.56 / 9.12 |
| 10万文件ReadDir(256) | 1 | 5,687,321项/s | 251,413项/s | 239,759项/s | 22.62 / 23.72 |
| 10万文件ReadDir+Info | 1 | 728,613项/s | 207,959项/s | 201,458项/s | 3.50 / 3.62 |
| 创建空文件并close | 1 | 76,327次/s | 16,428次/s | 14,125次/s | 4.65 / 5.40 |
| 创建空文件并close | 16 | 80,681次/s | 21,096次/s | 16,584次/s | 3.82 / 4.87 |
| chmod | 1 | 554,879次/s | 67,237次/s | 61,920次/s | 8.25 / 8.96 |
| chmod | 16 | 2,886,868次/s | 108,099次/s | 101,566次/s | 26.71 / 28.42 |
| 同目录rename | 1 | 131,343次/s | 19,741次/s | 18,405次/s | 6.65 / 7.14 |
| unlink | 1 | 120,560次/s | 33,119次/s | 32,967次/s | 3.64 / 3.66 |

10万文件`ls -ln --color=never`：XFS **0.400秒**，Bbolt **3.114秒**，Pebble **3.141秒**，耗时比分别为7.78和7.85。完整三轮、范围、P50/P99、O_PATH及16并发修改结果见[机器可读报告](metadata-xfs-comparison-20261112.json)。

## 从测量能定位到哪一层

热集stat的CPFS请求计数基本为零，说明VFS缓存确实能绕过挂载进程；这不是后端数据库每秒处理61万次查询。10万次宽集单并发stat则产生约6.35万次独立FUSE Lookup，Bbolt/Pebble的调用延迟P50均约13.5–13.9微秒。这条路径已从Namespace RAM索引取属性，因此再加一层相同的内存属性map，并不能消除FUSE往返和节点回调成本。

纯目录遍历每10万项产生约4,170次READDIRPLUS，而不是每项额外Lookup。源码中的ReadDirPage仍需在mutation锁下跨Barrier追平队列、读取有序数据库索引，再组装属性与协议回复；本轮没有把上述各阶段单独profile，不能把23倍全部归给数据库或某一把锁。应优先拆开分页、PLUS组装和请求往返成本。

`ls -ln`每轮额外产生100,001次GetXAttr查询，两引擎完全一致。真实xattr支持后，不能再用ENOSYS永久禁掉整挂载的属性查询来换速度；旧版关闭xattr时的ls结果不能作为当前性能。这里已确认查询数量，尚未追踪具体属性名及其CPU比例。

修改路径仍有同目录create排序、chmod/rename/unlink的Namespace修改门禁以及数据库单writer/事务成本。16并发chmod只从约6.7万升至10.8万次/s，而XFS升至289万，说明当前端到端并发扩展不足；锁、协议及事务各占多少仍需profile。本轮换Pebble没有拉近差距的量级，不支持“换数据库就能追平XFS”的结论。

## 工作负载与确认边界

每种文件系统分别准备1,024文件热集与10万文件单目录，均为空文件。每次随机查询100,000次，stat/O_PATH覆盖1和16并发；目录batch为256。修改阶段每份fixture含5,000文件，顺序create→chmod→rename→unlink，覆盖1和16并发，操作前后完整校验名字、模式、inode身份及删除结果。修改使用相同Go os API，rename包含标准库的目标Lstat，延迟包含标准EINTR处理。

三轮顺序采用XFS→Bbolt→Pebble、Bbolt→Pebble→XFS、Pebble→XFS→Bbolt。6份大数据集准备记录不算三轮修改样本；正式171份样本对应57个含system的组，各有三份且全部零错误。目录遍历用位图校验完整性；9次ls丢弃stdout，仅核对exit0，不声称逐行复核ls输出。

caller和daemon继承相同8CPU affinity及GOMAXPROCS=8，CPU没有独占保留。主机缓存保持热，不调用全局drop_caches；小热集在每次测量前预热，FUSE本地Entry/Attr TTL仍为1秒，不保证长用例全程命中。宽集按正常TTL测量；O_PATH可能命中VFS，其速度不等于数据库Lookup吞吐。

CPFS是自有CLI挂载、Local/raw、4MiB chunk、4 workers、32MiB解码缓存，目录页256，无staging/history/backup，sync-mode=backend，默认cached/write-through且不启用WRITEBACK_CACHE。原生XFS为现有`/data1`挂载，CPFS数据库和对象目录也在该盘；本轮没有数据payload或压缩吞吐。

表中修改速度测API返回，最后另做子目录、fixture根和其父目录fsync，不逐文件fsync。该barrier在utility完整结果校验之后，不能将其延迟简单加到API计时当作持久写吞吐；特别是XFS目录fsync不保证每个chmod子inode的权限已经持久，而CPFS Fsyncdir会同步元数据。daemon计数/CPU窗口还包含utility校验及Python目录遍历/barrier，caller CPU仅含子进程，不能混用分母。

## 修复、原始失败与收尾

第一次fresh Bbolt并发创建10万个唯一名字时19次EEXIST，整轮拒绝作为有效比较。调查发现确定的post-create取消窗口：Namespace已发布名字，Node.Create随后OpenData因原context取消返回EINTR，调用方重试O_EXCL得到EEXIST。`4ee0ee3`只让这一已提交操作完成首个句柄打开，保留Caller，本地脱离原取消、远端另限30秒；准入前取消不变。两引擎定点回归原版红、修后绿，全仓test/vet/build及真实挂载相关race通过。未逐次追踪原19次事件，不能据此声称全部根因已证实或测得修复的吞吐收益；修后各次新卷100k创建均零错误。

第二次原始O_PATH工具因一次EINTR停止，`e8b0c9e`仅重试只读open并记录次数，close仍只执行一次。第三次自定义raw chmod工具因一次EINTR停止且该文件模式未改；最终改用Go标准os.Chmod/Rename/Remove，其标准EINTR处理对所有文件系统一致。最终O_PATH仍实际发生Bbolt4次、Pebble1次中断，全部计入延迟后成功。三份旧attempt和失败JSON/log保留，未回填为成功。

独立审计核对全部171样本、336份raw JSON/stderr及7项源码/二进制摘要。两种引擎正常卸载后重新打开，hot/wide完整校验无误，修改fixture的目录重开后为空；close_errors为空且无自有挂载/进程残留。归属数据和原始日志保留在`/data1/compactfs-meta-xfs-osapi-m6t7v4a0`，索引由配对JSON绑定。

当前`/cpfs`未参与此负载，仍是旧版匹配schema6的程序；其进程外的安装二进制、配置SHA及挂载在测试后核验一致。本轮结果针对上述新版本隔离卷，不能当作当前生产挂载已升级，也不替代xfstests兼容性回归或多客户端一致性证明。
