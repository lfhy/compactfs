# Native 批次 context 复用筛选（未采用）

这条候选没有进入产品构建或真实挂载。四个 native 格子虽各少约16B和1个整数报告分配，API/连续Sync耗时中位改善仅约1.2%–2.8%，都未达到采前3%门槛；未改动的 bbolt hotP1 控制也超出3%回退门槛。完整32行和所有配对均保留，没有补采、换样本或改门槛。详细值与原件 SHA 见[JSON](metadata-native-context-validation-20261114.json)。这不是 FUSE/XFS 提速或整体目标达成。

## 变更与资格

Baseline 是 `d269fc91488f9a87dc14e5486bcbe22ad37483e5`。候选只改 `fs/meta/native_queue.go`：第一次已接收 async callback 才分配16B parent wrapper（本轮amd64布局），同 attempt 后续 callback 完成后换 parent；sync 保留原 context，Tx 布局不变。Deadline/Done/Err 屏蔽取消，Value 懒用标准 `WithoutCancel(...).Value` 保持 Cause 屏蔽。wrapper 不跨 attempt 复用，失败重试建立新准备状态；不能保留或并发使用 Tx。Value/String 自身仍可能分配，不能称全路径零分配。队列、owner、frame、WAL、确认和 Sync 边界未改。

共同的225行回归已单独提交 `181e249`：同 attempt 的 sync→async→async空→sync→async 检查不同 Value 身份、Deadline/Done/Err/Cause 及独立 frame；另检查真实 commit 同步拒绝后的整次重试、已取消父下 nested Range 冻结。三个 top/七叶都只在 callback 生命周期内观察 context，不要求候选布局或指针复用。主线全部780个 Go/模块输入与已验证 baseline 逐字相同。

两侧 `./fs/meta` 普通和 race 各785个测试 PASS 事件（含父级与子测试）、1个显式种子工具 SKIP、0 FAIL；各侧新回归20次普通（140叶）与10次race（70叶）通过。两侧构建 test ELF、保留编译逃逸记录。既有10项准备阶段 RAM 控制固定10000x，仅以两项 pure-sync 的 B/alloc 不增作控制；两侧分别同为1424B/25alloc、4104B/66alloc，短 RAM 耗时不作提速证据。QA外层 session50615/实际exit0；没有候选全仓资格或产品构建，未采用运行时不进入后续部署。

## 测量及全部结果

同 `/data1` XFS 隔离目录，Xeon Gold6336Y、Linux6.12、Go1.26.0，taskset0–7、GOMAXPROCS8、CGO0/GOWORKoff，未设置GOGC/GOMEMLIMIT/GODEBUG/GOEXPERIMENT，使用默认GC。每次普通复制同一已关闭 baseline 模板到独占卷，100k文件含 sentinel raw1B引用和xattr；模板 SHA/卷ID、完整 RAM 和普通 close/fresh 字段均校验。存储暖缓存、每 invocation 新引擎，无 cache drop；Go基准框架自身会GC。不测数据传输、压缩或RSS。

沿真实 Namespace/512有界队列、100µs/256合并和默认50ms SyncInterval；计时从 worker 放行至全部 join，紧接立即 Sync，分别记录 API 返回和连续 through-Sync。2M 操作/格，native/bbolt × hot1024/wide100k × P1/P16，固定 AB/BA 四进程，每格两次/侧。两侧1x资格另计。正式64,000,000成功API、32框架probe，资格16API；64正式invocation/128普通关闭代，另16资格invocation/32代，每次全100k预检/RAM/fresh核对。最短正式API窗 1.658578044s，均过1s门。外层 session60994/实际exit0。

下表是“两次耗时中位的 C/B−1”，负值更快；不是逐请求延迟或吞吐中位。B/alloc列为原基准整数输出的两次中位差；它不是RSS。3%只是允许进入后续确认的组件门槛，不能替代完整XFS验收。

| 格子 | API耗时变化 | 连续Sync耗时变化 | B/op差 | allocs/op差 | 耗时门 |
| --- | ---: | ---: | ---: | ---: | --- |
| bbolt/hot1024/P1 | +3.196% | +3.198% | +0 | +0 | 失败 |
| bbolt/hot1024/P16 | +1.634% | +1.632% | +0 | +0 | 通过 |
| bbolt/wide100k/P1 | +2.055% | +2.080% | +0 | +0 | 通过 |
| bbolt/wide100k/P16 | +0.090% | +0.128% | -1 | +0 | 通过 |
| native/hot1024/P1 | -1.577% | -1.584% | -16.5 | -1 | 失败 |
| native/hot1024/P16 | -2.813% | -2.795% | -16 | -1 | 失败 |
| native/wide100k/P1 | -1.231% | -1.256% | -15.5 | -1 | 失败 |
| native/wide100k/P16 | -1.240% | -1.245% | -16 | -1 | 失败 |

native四格须两种耗时中位比都≤0.97；bbolt四控制都≤1.03，所有单pair两种比≤1.10。所有分配和窗口门通过，四native时间门和bbolt hotP1失败；最大单pair比 1.051521656。不把四个小正值解释成稳定收益，也不把控制波动归因于未改动的bbolt逻辑。该候选/protocol停止，不通过降低门槛重新采用。

## 可复核范围及后续

独立离线复核从原 stdout/audit 以有理数复算3657项，核完整配对、显示舍入、1x/probe/正式计数、资格/控制、源码与ELF；integrity通过，性能门失败。其作者也审过runner，独立的是原始数据算术复核，不声称组织独立。全部 QA/基准命令无失败重跑；读源码过程曾有工具输出截断，不是基准失败。原件位于 `/data1/cpfs-native-context-l8lu921y`，各入口/命令/退出码/SHA 见JSON。

独立终态守卫确认2459源码/工具/模板绑定不变，两侧ELF不变，20个记录PID/SID均消失，自有卷/TMP/挂载/Unix socket为空，现有三挂载及生产二文件原样保留。失败路径的只读守卫由独立工具补充，不改冻结runner或把失败改为成功。主线只增加共同回归、指南和本报告；没有新产品、挂载、XFS、xfstests或部署。普通重开不代替掉电验证；此前[真实native/XFS对照](metadata-chmod-through-sync-validation-20261114.md)不与本轮组件样本池化，整体XFS目标仍未达。

下一候选先测新daemon首次 READDIRPLUS/Info 填充及实际请求/回复项数，再评估按单次wire reply统一验证属性epoch，保留逐项Lookup/当前pending属性、bridge引用和mutation期间零TTL回退。它目前只是源码假设；既有暖目录内核页命中数据不能当作首次填充基线。不重复本轮context候选。
