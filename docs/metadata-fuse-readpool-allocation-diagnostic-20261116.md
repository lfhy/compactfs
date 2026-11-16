# FUSE 大读缓冲新建次数诊断（2026-11-16）

四个固定的 create-close 诊断窗口均观察到 `readPool.New` 重复申请大缓冲，但其申请量不足以解释整个挂载进程的分配增量。本轮没有 A/B、XFS 控制或换池实现，不能判断缓冲池替换的吞吐收益，也不能确认重复分配由 GC 或 P 间迁移导致。主线与生产 `/cpfs` 保持原样；[先前指针池候选](metadata-fuse-readpool-screen-20261116.md)的真实回归负结果仍然有效。逐格数据和证据绑定见[机器记录](metadata-fuse-readpool-allocation-diagnostic-20261116.json)。

## 诊断方法

隔离工作树基于 `54e8f9b2159560a8f0d1ec727265d2764154469f`，仅在 vendored go-fuse `readPool.New` 的 `make` 成功后记录 server 内原子序号、申请长度、UnixNano 和实际 `runtime.GOMAXPROCS(0)`。没有逐请求、Get/Put 日志或计时，没有修改池策略、reader 数、权限、TTL、元数据或提交边界。原子序号应为唯一连续集合，并发日志行不要求按序号排列。打点本身有分配和同步日志 I/O，因此诊断时长不作为产品吞吐。

纯 Go、`GOWORK=off`、`-trimpath -buildvcs=false` 构建；诊断 ELF SHA256 为 `9dfd2a6a39d49906eb7705015fcc9483d74e855c988bed88d6efbda37f6090bd`。1551 项源码清单、补丁、构建记录及每代 `/proc/PID/exe` 均绑定。普通 `go test ./export/fuse ./fs/stat`、vendored fuse 包编译和 `CGO_ENABLED=1 go test -race ./export/fuse` 通过；没有将无测试文件的包编译称为 transport 行为回归，本轮也未运行完整根测试或 xfstests。

采前冻结四格及顺序：bbolt/P1、bbolt/P16、native/P1、native/P16，每格一次、50,000 次创建并关闭，不追加样本。主机 Xeon Gold 6336Y、Linux `6.12.0-211.73.1.el10_2.x86_64`、Go 1.26.0；隔离卷位于 `/data1` 的 `/dev/nvme3n1` XFS。raw、4MiB chunk、本地 worker、关闭 writeback/staging/history/metadata backup、独占元数据缓存 1h，保留 noatime、default_permissions 和默认 PLUS。没有 drop_caches、独占 CPU 或内核修改；继承 affinity 0–95，未设置 GOMAXPROCS/GODEBUG。所有 New 事件实际记录的 GOMAXPROCS 均为 96。

helper 的 API 计时之外，父进程记录启动子进程到退出的 Unix/monotonic 宽窗，包含启动、延迟排序、JSON 和日志保存；按该窗把 New 分成前/内/后。daemon MemoryStats 前后差分又包含元数据提交、后台工作和 stat RPC，与 helper 宽窗不同。申请字节是 `make` 长度，不是分配器取整后的堆字节；两列只能比较量级，不能算作精确因果占比。New 时间戳位于申请之后，也不等于分配开始时间。

## 四个单次观察

| 引擎 / 并发 | 宽窗内 New | 宽窗内申请 B | 混合窗 TotalAlloc B | 混合窗 GC 次数 | 首次挂载整代 New | 重开整代 New |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bbolt / 1 | 31 | 32,636,800 | 519,516,216 | 19 | 36 | 7 |
| bbolt / 16 | 86 | 90,540,800 | 1,091,598,704 | 33 | 91 | 5 |
| native / 1 | 30 | 31,584,000 | 469,717,200 | 16 | 34 | 6 |
| native / 16 | 37 | 38,953,600 | 465,917,616 | 14 | 42 | 7 |

每次申请均为 1,052,800B。首次挂载在宽窗前分别有 5/5/4/5 次，宽窗后均为零。四格 Unix 与 monotonic 时长差分别为 1010/902/806/754ns，低于采前 5ms 门槛；这不能排除所有瞬时墙钟调整。混合窗 GC pause 累计分别为 3,694,146/5,700,844/2,876,103/2,662,104ns，不能据此把所有 GC CPU、分配或 API 等待归给读缓冲。

bbolt/P16 的进程分配比 P1 多约 572MB，而宽窗大缓冲申请差约 58MB。这只支持“大缓冲不能解释全部增量”，没有隔离出其余分配来源。四格没有重复采样或相同负载的无打点对照，不将引擎间差异写成稳定优势，也不与旧的 8P profile、先前 A/B 吞吐直接混算。

## 校验与证据

200,000 次 create-close 全部成功。API 后真实目录 fsync，检查队列/raw pending 与错误为零，完整检查每格 50,000 个名字及普通文件类型、0644、size=0、Nlink=1、owner。普通卸载后无 reseed 重开同一卷，逐项 inode、mode、size、nlink、uid、gid、rdev、blocks、atime_ns、mtime_ns、ctime_ns 及目录属性完全一致。8 代 daemon 均正常卸载、退出 0；这是正常关闭重开验证，不是断电恢复、单独的 ServeDone 观测或完整兼容性认证。

SDK 重开会以写模式打开 `mount.log`，因此首次挂载日志、命令和配置在重开前重命名为 `generation0-*`，重开另存 `generation1-*`，两代均保留原始文件及 SHA。独立审计重算 8 代原始日志、46 条命令及源码绑定，共 4122 项检查、零失败。主任务另重算 158 项产物及 1551 项源码 SHA、日志序号/宽窗计数、MemoryStats 差分、原卷属性摘要和生产文件守卫。没有自有挂载、进程或 socket 残留。

证据根：`/data1/compactfs-readpool-new-diagnostic-i8fj19m5`。`formal/report.json` SHA256 为 `51a12a08d8cfaa40dc0a42dbdd656e10b166896068a4c24b7300ed6ef94b1c66`，最终产物绑定为 `artifact-receipt-final.json`。原始计划保留采前的 prepared 状态，完成状态另见报告和审计；没有事后改写计划。当前证据可用于决定后续诊断范围，不能作为换池已优化或已达到 XFS 的结论。
