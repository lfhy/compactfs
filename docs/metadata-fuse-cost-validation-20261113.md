# 属性锁候选回退与 FUSE 往返成本验证

本轮拒绝属性事务分片候选，保留已验证的 `6c1ecaa` 运行路径。独立 RAM FUSE
对照仍明显慢于 XFS；整体目标尚未达成。精确轮次、身份及证据 SHA 见
[JSON](metadata-fuse-cost-validation-20261113.json)。

## 属性准备并行没有带来收益

候选 `ecf9c5c6e9a79162c1a3310e7884e8909866b479` 只存在于隔离克隆：
UpdateAttributes 改取 mutationMu 共享侧，并复用 Create 父目录使用的 256 个分片。
同 inode 和创建父镜像保持排序；引擎、编码、同步边界与 FUSE 缓存不变。

| chmod API 接受吞吐，次/s | 保留基线 P1 | 候选 P1 | 保留基线 P16 | 候选 P16 |
|---|---:|---:|---:|---:|
| 内核缓存开启 | 73,222 | 72,685（−0.73%） | 205,327 | 186,875（−8.99%） |
| 内核缓存关闭 | 39,732 | 39,646（−0.22%） | 133,959 | 124,192（−7.29%） |

本轮 XFS 为 453,928 / 2,539,402 次/s。候选 P16 三轮均慢于基线，全部七个候选
文件已从主树撤回，没有把减少某把锁的等待当作优化完成。源码、测试和失败变异
仍保留在隔离克隆及外部证据中。

双方复用同一个十万文件卷，每个样本正常关闭、重开；30 个正式样本、10 组各
三轮，共 2530 万次 API chmod，另有 300 万次不计时重置。主组 Latin 顺序、关闭
缓存组 AB/BA/AB；每个窗口至少两秒且完成至少两个整 pass，0600/0644 交替。
完整验证名字、inode、类型、权限、属主、大小、链接数和三时间，92 条重开摘要
链接一致。四次只读 statx 中断均成功重试，未替换失败样本。

新 21 叶测试及 race 通过；移除共享分片后六叶检出真实字段或 Nlink 丢失，旧全局
锁则三叶无法满足新并行进展断言。候选全仓 test、vet、纯 Go build、相关 race
通过；真实内核回归 80 叶通过，其中 69 个 mounted 叶，无跳过。这些是被拒候选
的检查，不是新主线功能，也不是完整上游 xfstests。

独立 16 inode 热集锁采样显示等待转移到 RAM 发布 mu：bbolt 候选累计等待约
151ms，openMu 仅约 0.002ms。不据此继续拆分 openMu；累计 goroutine 等待也
不能当作 daemon 墙钟占比。包内微基准约 ±3% 的变化没有预测出实机 P16 回退。

## 移除引擎后，当前请求路径仍有差距

另建一个最小 RAM Node，真正更新 mode/ctime，以每 inode mutex 保护属性；
不经过 core、Namespace、数据库或持久化。仍使用当前 Go-FUSE bridge、相同
helper、十万文件、路径各级字节长度、CPU0–7/GOMAXPROCS8、P1/P16 的 AB/BA/AB 三轮交错。
LOOKUP/GETATTR TTL 为一小时，SETATTR 回复 TTL 为零，与产品实际 wire 行为一致。

| 独立 RAM 对照的三轮中位，次/s | P1 | P16 |
|---|---:|---:|
| 最小 RAM FUSE | 93,149 | 434,861 |
| 同轮独立 XFS | 429,949 | 2,635,460 |
| XFS / RAM | 4.62× | 6.06× |

12 个正式样本全部完成正常和强制 fresh 属性校验，RAM 计时内 LOOKUP/GETATTR
均为零，SETATTR 数等于成功 API 操作数。三个 daemon 均普通卸载并退出，PID、
socket、mount 无残留。挂载前 smoke 失败和严格协议计数失败的旧 attempt 保留，
不混入中位数；旧 attempt 多出的一个 SETATTR 未追踪原因，标准 os.Chmod 的
EINTR 重试只是可能解释。

RAM 参考降低了工作量和持久化要求，不能称为同语义替代、数学性能上限，也不能
与另一轮产品成绩相减来精确归因数据库成本。它表明：当前实现中，即使去掉引擎，
请求处理路径仍值得单独优化。

## 下一步与范围

后续分别验证短 RAM 发布和 FUSE 请求传输。克隆设备 FD 只是待测方向，必须保留
请求原 FD 回复、interrupt、取消、全局内存预算及关闭所有权，尚未实现或计算收益。
[Linux 6.14 的 FUSE-over-io-uring 文档](https://docs.kernel.org/6.14/filesystems/fuse-io-uring.html)
描述了另一种传输，但仍需要经典接口处理通知等请求；当前 6.12 主机配置没有
CONFIG_FUSE_IO_URING，当前 Go-FUSE 也未实现该传输，本轮没有相关性能结果。

两组测试均在 `/data1` 隔离资源运行，不清全局缓存，不格式化设备。
产品组为 bbolt、raw/4MiB、默认 SyncInterval、backend sync，无 staging/history/
backup；计时是 API 接受，后续完整验证可提前排空队列，不能称逐文件持久吞吐。
CPU 亲和不是预留。26 个产品挂载和三个 RAM 挂载均结束；生产二进制、配置和
`/cpfs` 未替换。未重测其他元数据操作，不改写之前热 stat/目录及历史报告的结果。
