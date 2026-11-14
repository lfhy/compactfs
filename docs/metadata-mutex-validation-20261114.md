# Native FUSE chmod 的全局写锁争用诊断

两组真实挂载诊断均完成，各640万次chmod、零错误，完整字段与普通卸载重开校验通过。全局元数据写锁对应热点样本98.138549%、宽集样本97.329677%的**差分mutex样本累计等待**，支持优先筛选缩小锁范围；不是API墙钟占比或预计提速。本步没有采用候选、改变主线/生产运行时或达到XFS目标。[JSON](metadata-mutex-validation-20261114.json)保留原件、精确整数及收据。

固定hot1024×6250遍、wide100k×64遍，均P16、各自完整新建100k空文件并持久化，普通重开不重新seed。每轴仅一个诊断样本，不进入性能采用分母，也不与[旧连续Sync对照](metadata-chmod-through-sync-validation-20261114.md)池化。

| 场景 | API→立即Sync秒，仅采样上下文 | 差分contention数 | 全部累计delay ns | 全局写锁delay ns | 全局锁占累计delay |
| --- | ---: | ---: | ---: | ---: | ---: |
| hot-P16 | 29.902918434 | 1699823 | 149744718566 | 146957294581 | 98.138549% |
| wide-P16 | 31.886840871 | 2123718 | 351311347414 | 341930199691 | 97.329677% |

精确归属依据[attributes.go](../fs/meta/attributes.go)中第25行defer的mutationMu.Unlock包装栈，区别于第74行RAM表mu.Unlock。全局锁contention分别1330400/1527649；RAM锁delay分别376159026/540801492ns，另有NativeEngine.Sync的128571375/126004815ns，不混入全局锁。Go raw的228/194个差分sample合计，与独立Python对两份原protobuf累计after-before得到的contention和delay总量一致；全局锁归属单独核对，互斥分类闭合、无负差，不重复累加inclusive调用链。

临时ELF从冻结baseline92a59dc构建，仅overlay main的env精确opt-in mutex fraction1和stat私有socket端点。存储、队列、格式、原API→worker join→立即Sync主体与确认边界不改。源码、产品及helper分别绑定SHA；主线777个Go文件与go.mod/go.sum仍逐字等于baseline。所有正式构建CGO0/GOWORKoff，CPU0–7/GOMAXPROCS8；helper/seed用asyncpreemptoff=1，daemon默认GC；raw4MiB、worker4/read4、32MiB读缓存、backend同步，无staging/history/backup。

helper在全部预观察后、API时钟前读取before；计数与API→立即三目录fsync的连续时钟发布后读取after，随后才做clock/resource/metadata后观察和完整验证。双输出独占0600预留，单次有界UDS GET，无覆盖/自动重试；核状态、字节、SHA、content-type、实际fraction响应头和contentions/count、delay/nanoseconds类型/period1。before失败不dispatch，after失败保留mutation计数并判失败，不重放负载。

先完成3个top/16叶合成资格和既有stat内存profile端点测试，再做100k种子/2048次chmod的真实挂载资格。prepare63947、资格18634及固定两例56793均实际exit0；独立资格审阅后才放行正式诊断。结束后同一16叶采集器race检查55995实际exit0，无race报告；仅race工具CGO1，不新增FUSE性能样本。既有stat内存profile资格中的GC发生在独立测试进程，正式daemon/helper没有forcedGC、CPU/heap profile或dropcache。

锁采样fraction1本身有开销；累计waiter delay可随多个等待者相加超过墙钟，不是持锁时长。init也采seed，前后差排除已完成的早期记录，但跨界等待、profile HTTP/编码及后台活动仍可能进入差分，晚unlock可能不在窗口。mutex不覆盖channel队列与内核等待，也不能细分锁内编码、准入和RAM发布各占多少。当前没有不采样配对控制，不能由本表估计提速。

[旧分片属性锁候选](metadata-fuse-cost-validation-20261113.md)在当时bbolt正式P16负收益，负结果保留；当前native没有在该cohort正式被否定。这次证据只支持另立native筛选：与Create共享现有parent/inode stripe，同inode保持准入至发布顺序，目录属性与创建互斥，structural/chunk/Load等保留全局写侧。必须覆盖满队列、取消/拒绝、字段合并、目录Nlink/时间及Sync/fresh，且守住P1开销；不能把同一旧机制称作新算法或承诺收益。

最终核1616项诊断绑定和14项分析绑定未变、104份日志SHA吻合；62个已记录PID及55个SID为空，3个owned mount/socket及4个tmp无残留。生产二进制/配置和/cpfs、/mnt/model、/data1三个原始mount行未变。普通fresh不代替掉电恢复或完整xfstests。
