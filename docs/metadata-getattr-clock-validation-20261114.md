# CREATE 统一时钟属性租约验证（2026-11-14）

**采用本轮局部优化，整体 XFS 目标仍未达到。** 固定三轮、18窗、75497472次创建全部成功；split三对吞吐提高9.14%/12.30%/9.62%，GETATTR减少约49.99%；shared三对为+2.47%/−0.59%/−2.09%，均通过事先固定的逐对门槛。六个候选/XFS配对仍全部落后，不能把减少请求当作已达到XFS。

这轮候选修改了[上一版被拒的范围筛选](metadata-getattr-scope-validation-20261114.md)的时钟表示及溢出规则，先通过新的固定筛选，再执行完整XFS对照；上一版shared−4.83%的失败和JSON原样保留。源码、全部18行/12配对、输入及收据SHA见[JSON](metadata-getattr-clock-validation-20261114.json)。没有生产部署。

## 实现与语义

只有实际具体 `*core.FileSystem` 的 CREATE 按parent**协议NodeID**选择256个固定stripe；新增child首次回复前不可达，parent进入core前的 `InodeNotify(-1,0)` 保留。GETATTR只因generic修改或自身stripe的修改撤销属性租约，碰撞保守撤销。其他12种修改保持generic范围，包括无inode列表的普通WRITE；未知Access及嵌入/覆写wrapper回退原全局范围。Lookup和READDIRPLUS继续使用原global stamp，EntryTTL政策不变。

所有begin/end在原短mutex下推进同一uint64时钟，再写相关domain的last-clock；GETATTR保存单个8字节stamp，验证generic/自身stripe均inactive且last-clock不晚于stamp。查询开始前已有相关修改时，其未结束会被active拦住，已结束则end时钟必然更晚。即使修改发生在用户态验证后，已有parent通知仍保护late-wire窗口。达到MaxUint64后的下一次推进永久标记耗尽，GETATTR及Lookup/PLUS的AttrTTL归零，不能回绕复用旧stamp；EntryTTL仍按原政策。

固定stripe数组4096字节、generic状态16字节，无map、inode引用或新goroutine。与上一版24字节stamp不同，本轮是统一时钟和8字节stamp；不可变策略/notify位于数组前。仍有两次原短mutex临界区，任何notify/bridge/存储I/O均不持锁。成功begin后的调用方defer end，通知失败由begin自己平衡，不能再次end。ENOENT允许继续，EIO/ENOSYS在提交前失败。

只改FUSE的两个运行时文件，另加四个边界测试文件。core、Afero、blk、卷格式、公共option、CLI/TOML及同步确认边界没有新增行为；不声称跨导出失效或分布式线性一致缓存。

## 条件与预设门槛

源基线 `cb8f13974eafaaf011660bc0c6cc5c614a27f9a0`。现有Linux6.12.0-211.73.1.el10_2.x86_64、Xeon Gold6336Y、Go1.26.0、`/data1` NVMe/XFS；产品纯Go、GOWORK=off。helper/daemon均CPU0–7、GOMAXPROCS=8，只有共同helper启用 `GODEBUG=asyncpreemptoff=1`，没有独占CPU。ELF无内嵌VCS字段，以源码冻结及SHA绑定：

- baseline：`c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`。
- candidate：`f217eae37d810d26b8a4ee5d456031337010d8715fb3e66cebaac855335f78e2`。
- formal helper：`e56cd03bfeb0ae4a403983f39d12af1dd540d7f655a25ddae2b8654414dcdb42`。

native、raw/4MiB、worker4/read-worker4、32MiB读缓存、queue32、backend同步；history/staging/writeback/metadata-backup关闭。本地cached/write-through、长元数据缓存开启、默认PLUS。每窗新卷100000个base文件，计时外建立并正向预热16个同深度parent，不预查目标名字。P16各worker执行一次不重放的空文件 `O_CREAT|O_EXCL` open/close，总N4194304。shared全部写parent0、另15个为空；split各worker写独立parent，各262144文件。

[正式计划](/data1/compactfs-getattr-clock-formal-7sy49el9/plan.json)在采样前冻结：资格全部通过、每窗至少5秒、split**每对**吞吐至少+3%且GETATTR至少减少25%、shared**每对**回退不超过3%。三轮每布局各系统在每个位置出现一次，不能称完全控制carryover及布局顺序。N按此前最快XFS估计固定，不通过短窗后扩N或补采。18窗最短7.858241160秒，所有逐对门槛通过。

FUSE实际noatime，宿主XFS为relatime，差异保留；无宿主remount/drop_caches。API计时内不做fsync，计时外seed严格同步4目录，结束严格同步全部16parent及job/work/root共19目录。API返回不是持久吞吐。正式期间不并行Go测试、其他基准、CPU/trace/profile采样；离线准备/审查只读源码及小型工具材料，不声称宿主绝无其他活动。

## 全部正式窗口

| 顺序 | 轮次 | 版本 | 布局 | API秒 | GETATTR | helper CPU秒 | daemon CPU秒 |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| 0 | 0 | xfs | shared | 65.710625263 | — | 470.402781 | — |
| 1 | 0 | baseline | shared | 241.936678716 | 5395670 | 86.477075 | 327.34 |
| 2 | 0 | candidate | shared | 236.103657096 | 5282476 | 85.373551 | 324.64 |
| 3 | 0 | candidate | split | 142.272394643 | 4194288 | 78.971879 | 340.76 |
| 4 | 0 | baseline | split | 155.272544644 | 8387689 | 91.160178 | 379.33 |
| 5 | 0 | xfs | split | 7.858241160 | — | 56.496468 | — |
| 6 | 1 | baseline | split | 157.983279709 | 8386064 | 90.719155 | 377.38 |
| 7 | 1 | xfs | split | 36.228812498 | — | 68.459482 | — |
| 8 | 1 | candidate | split | 140.675344010 | 4194288 | 79.212817 | 336.15 |
| 9 | 1 | candidate | shared | 225.377469791 | 5255374 | 84.357167 | 311.37 |
| 10 | 1 | xfs | shared | 66.012922947 | — | 474.233610 | — |
| 11 | 1 | baseline | shared | 224.056327558 | 5495877 | 84.991833 | 320.70 |
| 12 | 2 | baseline | shared | 236.817750371 | 5404985 | 86.525841 | 331.01 |
| 13 | 2 | candidate | shared | 241.883136869 | 5483724 | 87.200407 | 336.39 |
| 14 | 2 | xfs | shared | 88.233978590 | — | 627.629028 | — |
| 15 | 2 | xfs | split | 8.061590009 | — | 57.323135 | — |
| 16 | 2 | candidate | split | 140.758232378 | 4194288 | 81.169178 | 339.33 |
| 17 | 2 | baseline | split | 154.292808243 | 8386739 | 92.425773 | 380.61 |

native每窗LOOKUP均4194304。helper CPU为RUSAGE_SELF，daemon为全进程/proc tick差分，两者为API邻接观察窗；XFS只含helper CPU。不能由混合CPU或GETATTR减少直接归因某锁、指令或精确API成本。

| 轮次/布局 | C/B吞吐变化 | GETATTR减少 | 混合CPU/操作变化 | XFS/C吞吐倍数 |
| --- | ---: | ---: | ---: | ---: |
| 0 shared | +2.470534210% | 2.097867364% | -0.919131720% | 3.593081882 |
| 1 shared | -0.586190906% | 4.376062274% | -2.456215578% | 3.414141652 |
| 2 shared | -2.094146191% | -1.456784801% | +1.450070965% | 2.741383090 |
| 0 split | +9.137506987% | 49.994712489% | -10.788386532% | 18.104864911 |
| 1 split | +12.303460724% | 49.985022771% | -11.266061354% | 3.882968674 |
| 2 split | +9.615477288% | 49.989048187% | -11.106262570% | 17.460356111 |

split的XFS三窗7.858241160/36.228812498/8.061590009秒波动很大，全部保留，不择快慢、不以合并中位数隐藏。候选shared仍落后XFS2.74–3.59倍，split落后3.88–18.10倍。这是本次P16 CREATE API条件下的完整配对，不能外推到相同持久吞吐、所有缓存状态或其他元数据操作。

## 资格、工具失败与校验

两个运行时文件与四个测试文件逐字采用已资格/实测源码。采用后核对385项运行时输入全部相等，主线标准纯Go构建通过；另以 `-trimpath -buildvcs=false` 构建的ELF与实测candidate SHA逐字相同，因此没有为只改文档重复完整性能或全量资格。相关普通/race各146 PASS、26 SKIP、0 FAIL；全仓2216 PASS、28 SKIP、0 FAIL，vet与纯Go构建成功。六组真实内核相关78 PASS、0 SKIP；scoped CREATE late-wire的三引擎race另3 PASS。14个既有范围边界加9个时钟叶子覆盖NodeID≠Attr.Ino、碰撞、相关/无关重叠、空ID generic WRITE、通知失败平衡、wrapper、Lookup/PLUS及饱和边界。真实late-wire在整个raw包装外暂停已带长TTL的parent GETATTR，经内核CREATE后释放，普通fstat核对core；dup FD由查询线程关闭，先join查询及挂载，再关借用core。不是完整xfstests，也不改写之前codec取消回归的历史失败。

R5固定八窗筛选N524288，共4194304次创建，16普通代、64命令，451项独立检查通过；shared两对+2.404191276%/+4.084261888%，split+26.970383561%/+13.198375207%。筛选本身不够采用，本报告采用依据是随后18窗完整正式结果。其前四窗小验证1024次创建、8普通代及238检查通过。

正式helper首次QA01有34 PASS/1 FAIL，失败为原有 `TestParentGeometryDirectoryDigestFollowsItsOwnReads` 的两次digest不同；原失败没有逐字段记录，**原始原因仍未知**。只读atime小探针01未复现；探针02受控制造未来mtime，证明relatime目录读取可推进atime，但不是原失败的根因证明。收据及原源码快照原样保留。

helper第二版在API外、完整成员/Info检查后，对17个被摘要目录执行严格atime稳定化：NOATIME/NODIRATIME不额外读取；RELATIME要求atime严格晚于mtime/ctime，否则在同一2秒retry预算内按需1ms timer及独占FD读取，错误、未知策略、耗尽均失败，不删字段、不放宽digest。单个syscall仍由helper/case总deadline约束，不能把2秒称硬中断保证。QA02普通/race各49 PASS、0 SKIP/FAIL，vet/build成功；runner20项模拟通过，独立helper14项审查通过。六窗挂载资格1536次创建、8普通代、44命令及423检查通过。正式36份verify共612条atime记录：408 NOATIME/NODIRATIME、204 RELATIME；额外read/timer均0，原全部字段仍参与摘要。

正式共18组完整成员及普通/FORCE_SYNC/Info/前缀digest核验。native每例普通卸载、stockWait、processwait0后以新进程打开原卷，无reseed，完整重验；24普通native代，不冒充显式ServeDone或掉电恢复。XFS只是同owned目录的fresh helper核验，无宿主重挂。108 helper、132命令、264 stdout/stderr日志均核SHA；自有PID/SID/socket/mount清空，生产二进制/配置和 `/cpfs`、`/mnt/model` 挂载行不变，实验schema7卷没有打开生产schema6卷。

实际外层进程2026-11-13T21:42:13Z启动，23:49:06Z结束，退出码0且PID缺席。独立冻结checker1212项、0 mismatch，验证1605项输入及另2份生产绑定；独立算术审查1222项、0 mismatch，另复算全部18行/12配对及264日志。首个离线解析误把helper SID字段用于24条product stat命令，KeyError后未写终态；原attempt01记录保留，修正解析后只读原样本，没有补采或修改冻结输入。独立性指终态直接读JSON/log/hash/进程守卫，部分审查者也参与过测试/runner编写，不是完全独立实现审计。结果复核未重跑性能、未重新遍历dataset。算术收据的 `adoption_authorized_by_this_review=false` 仅表示该审查不自行授权；其预设正式门槛为PASS，主代理依已有用户授权采用本局部优化。

## 证据及后续

- [候选源资格](/data1/compactfs-getattr-clock-jgl_8h1z/qa/source-01/receipt.json)、[静态源审查](/data1/compactfs-getattr-clock-jgl_8h1z/qa/source-independent.json)、[筛选终态](/data1/compactfs-getattr-clock-jgl_8h1z/qa/screen-independent.json)。
- [helper QA01原失败](/data1/compactfs-getattr-clock-formal-7sy49el9/qa/helper-01/receipt.json)、[QA02](/data1/compactfs-getattr-clock-formal-7sy49el9/qa/helper-02/receipt.json)、[挂载资格](/data1/compactfs-getattr-clock-formal-7sy49el9/qa/mounted-qualification-independent.json)。
- [正式原结果](/data1/compactfs-getattr-clock-formal-7sy49el9/formal-run/results.json)：SHA `a7f10fa838a17adc7b08d104dff0df3112ddbe6b90cad269bce9d66b463b49cb`；[实际退出](/data1/compactfs-getattr-clock-formal-7sy49el9/formal-outer.json)。
- [独立终态](/data1/compactfs-getattr-clock-formal-7sy49el9/qa/formal-independent.json)：SHA `37f3866e0edaf82ca9fd83e7611053e0b83a401caace0e881c602bc3a7fa5885`；[独立算术](/data1/compactfs-getattr-clock-formal-7sy49el9/qa/formal-metrics-independent.json)。

下一步对采用后的同一运行时定位chmod P1/P16的CPU、分配及必要的前台等待，再处理rename、冷目录填充与全套目标。当前报告没有新的chmod/rename/热宽集/首次遍历成绩；继续使用现有机器，整体目标保持未完成。
