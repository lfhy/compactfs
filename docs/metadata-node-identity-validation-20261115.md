# FUSE Node 身份快照筛选（未采用）

候选将 amd64 Node 逻辑大小从368B降至224B，Names/Info 每10万条目的配对累计分配中位分别少18109560B/18125500B，但配对耗时中位仅改善 **2.067%/2.606%**，两组均未过采前5%门槛。24个样本全部保留，候选停止，未进入确认或主线；详见[JSON](metadata-node-identity-validation-20261115.json)。整体 XFS 目标仍进行中。

## 改动与资格

基线 `e2688097`，依据[首次填充诊断](metadata-first-directory-fill-diagnostic-20261114.md)另建隔离 worktree。只有 `node.go`、`mount.go`、`raw.go` 三个运行时文件改变：Node.Entry 从完整 meta.Entry 变为 Inode/Kind/Parent/Name 四字段 NodeEntry，构造时明确投影。它有意改变公开 Go 字段类型；Parent/Name 仅为构造别名，不能作实时路径。属性、pending 大小/时间和权限仍取当前 Access 结果；没有双 adapter、永久 inode 缓存或省略属性查询。bridge 引用、FORGET、打开 orphan、目录 `..`、TTL、同步及持久格式不变。

仓内既有构造测试同步适配；真实远端测试在原 Access.Lookup 返回处捕获并核对 Chunks/Xattrs 为 nil，正/负查询各一次 RPC、pending 属性和别名断言保留。候选普通/race `./export/fuse ./fs/option` 各254 PASS、26 SKIP 事件（229 PASS 叶）；选定8个真实挂载 top 各77 PASS 事件、66 PASS 叶，无失败。覆盖分页 PLUS/AUTO、目录缓存/mmap、晚回复、权限、打开删除/替换、硬链接和时间。后四类现有夹具只有 bbolt/Pebble，不称 native 全语义覆盖或完整 xfstests。

候选纯 Go 产品构建、实际 helper `-h` 及 sizeof 命令通过，QA外层实际 exit0。368→224B 是本轮 amd64 编译布局；不是分配器尺寸、每项实测 heap/RSS，也没有单独 Entry allocation 可省去。基线复用 `f217eae3…` ELF，当前主线 Go/模块与其源版本 `92a59dc` 只有测试差异；候选 ELF 为 `b7820706…`。没有新全仓、vet 或主线产品构建。

## 测量与全部配对

同 `/data1` XFS 隔离目录、Xeon Gold6336Y/Linux6.12/Go1.26.0，taskset0–7、GOMAXPROCS8、CGO0/GOWORKoff；daemon 默认 GC/抢占，仅相同 helper 设置 asyncpreemptoff。native/default50ms SyncInterval、backend模式、raw/4MiB、无 staging/history/备份、kernel metadata cache 开启、默认 PLUS、direct IO 关闭。100k空文件、一个目录、P1、用户批次256，计时含 open、遍历、成员/重复检查、Info 与 close，不测压缩或数据 I/O。

六轮各两操作、每格 B/C；操作顺序和 B/C 顺序采前分别固定，各操作三对 BC/三对 CB。每例复制相同已关闭卷、新 daemon/VFS，底层暖存储且 native 启动预加载 RAM；目标无预访问。计时后完整字段校验、正常关闭，再对同卷新 daemon 重验并正常关闭。最短正式窗0.507秒；这是组件筛选，不能把短窗小差异当稳定提速或与旧暖读/XFS数据池化。

时间变化为每对 C/B−1，负值更快。分配列为相邻 daemon TotalAlloc 增量的 B−C，含控制与后台工作，并非精确每 Node 分配；Heap/GC原值（包括负 Heap 增量）在JSON中保留。

| 配对 | 操作 | B秒 | C秒 | 时间变化 | 少分配 B |
| --- | --- | ---: | ---: | ---: | ---: |
| r00-a0 | Names | 0.515440671 | 0.507004460 | -1.637% | 16051632 |
| r00-a1 | Info | 0.637635977 | 0.629059079 | -1.345% | 10750592 |
| r01-a1 | Info | 0.636747517 | 0.623611929 | -2.063% | 19191952 |
| r01-a0 | Names | 0.537525709 | 0.522507093 | -2.794% | 18121424 |
| r02-a0 | Names | 0.527770276 | 0.536477406 | +1.650% | 14932112 |
| r02-a1 | Info | 0.662128025 | 0.651057249 | -1.672% | 18134888 |
| r03-a1 | Info | 0.672991502 | 0.651498471 | -3.194% | 19194048 |
| r03-a0 | Names | 0.545246372 | 0.548715319 | +0.636% | 18097696 |
| r04-a0 | Names | 0.560734141 | 0.529901809 | -5.499% | 19172920 |
| r04-a1 | Info | 0.670813961 | 0.642218872 | -4.263% | 15976280 |
| r05-a1 | Info | 0.672256108 | 0.651082702 | -3.150% | 18116112 |
| r05-a0 | Names | 0.548805264 | 0.535101841 | -2.497% | 19237936 |

两组各六对时间比中位须≤0.95，所有单对须≤1.10，各组逐对 B−C 分配节省的中位须≥10000000B。时间门均失败，分配门和所有单对控制通过；不能用一对−5.499%替代组门槛。双方耗时随轮次有上升，保留交错顺序与全部样本，不调整分母、补采或归因单一原因。

## 复核及后续

24例共240万成功条目、48普通 daemon 代、120条命令和240份命令日志，实际外层 exit0。每例六计数增量仍为 LOOKUP1/GETATTR0/OPENDIR1/READDIR0/PLUS4169/GETXATTR0；内部 PLUS Lookup 不算独立请求。完整字段摘要 `f7221f8c…`、无 reseed 的 fresh 重开和复制文件 SHA 均通过；普通关闭不代表掉电验证。

独立有理数复算1627项完整性通过，性能门失败，二者分别报告。checker 在采样期间准备，计划/顺序/分析规则采前冻结，不能倒称 checker 代码采前冻结。最初计划的计时措辞矛盾在实现/QA/采样前另存 v2修正；静态审查发现缺 cases 父目录后，采样前创建自有空目录。没有失败命令或有效样本重跑。原件 `/data1/cpfs-node-identity-1dm1hc12` 保留全部计划、补丁、源/ELF、命令、退出码及SHA。

终态守卫核2034输入绑定、175个记录 PID/SID 消失，自有挂载/socket/TMP为空，生产二文件及现有三挂载不变。主线只增加本报告与索引，没有采用 NodeEntry 类型变更或更新 `/cpfs`。下一步先区分逐项处理与请求往返/内核等待的成本；不继续以缩小这个对象或降低门槛代替性能证据。本轮没有匹配的直接 XFS 对照，整体目标未完成。
