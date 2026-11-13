# CREATE 属性租约范围筛选（2026-11-14）

按父目录限制 CREATE 的 GETATTR 失效范围，在两轮分散目录中将吞吐提高14.57%和15.45%，GETATTR减少约49.95%。但共享目录首对吞吐下降4.83%，超过运行前固定的3%回退门槛。因此**本候选不采用，不补采同一筛选，不部署**。主线运行时保持原状，整体XFS目标仍未达到。

本轮验证[布局对照](metadata-parent-geometry-diagnostic-20261114.md)提出的无关目录失效假设。八个窗口全部保留，完整数值、源码/ELF与收据SHA见[JSON](metadata-getattr-scope-validation-20261114.json)。本轮没有新增XFS测量。

## 候选与测试条件

外部根为 `/data1/compactfs-getattr-scope-y0cnty9j`，baseline/candidate均基于干净 `6f24d2d750b73411407a85490f9ce680bb702572`。候选只修改 `export/fuse/metadata_coherence.go` 和 `raw.go`，不修改引擎、日志、卷格式、同步边界或三种导出的共享选项。

只有实际具体 `*core.FileSystem` 的 CREATE 使用parent协议NodeID的256个固定stripe之一。已存在的parent属性在提交前仍发送 `InodeNotify(-1,0)`；新child首次回复前不可达。GETATTR只因generic修改或自身stripe修改撤销属性租约，碰撞仍保守撤销。其他修改，包括无显式inode列表的普通WRITE，保持generic失效；Lookup与READDIRPLUS仍使用原global stamp。未知Access及嵌入/覆写wrapper保留全局范围，不能通过继承接口假冒core保证。

没有新增map、保留inode引用或后台任务。stripe数组4096字节，generic状态16字节；GETATTR stamp从16变24字节，仍有原来的两次短mutex临界区。shared场景没有省去parent失效或必需请求，却增加了状态读写；这是源码差异，未经成本采样，不能据此断言首对回退的原因。

现有Linux `6.12.0-211.73.1.el10_2.x86_64`、Xeon Gold 6336Y、Go1.26.0、`/data1` NVMe/XFS，CPU0–7及GOMAXPROCS=8。产品纯Go、GOWORK=off；仅共同helper设 `GODEBUG=asyncpreemptoff=1`。二进制不含内嵌VCS字段，源码冻结与ELF SHA绑定：

- baseline：`c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`。
- candidate：`c23094dffe5373c6efa95ac9b3f072e29033ee838d4f452dc805d259feb25583`。
- 共同helper：`8e42a6de104329925018de3045434c117ee09311cb8cfcbdd2088f7821aec05a`，与布局对照的源码、测试及ELF逐字相同。

native、raw/4MiB、worker4/read-worker4、32MiB读缓存、queue32、backend同步；history/staging/writeback/metadata-backup关闭。长元数据缓存开启、本地cached/write-through、默认PLUS、实际noatime。每窗新卷有100000个稳定base文件，在API计时外预建并正向预热16个同深度父目录，不预查目标名字。16个worker各完成一次不重放的空文件 `O_CREAT|O_EXCL` open/close，共524288个全局编号新名字。

shared全部写parent0，另15个parent保留为空；split每worker写自己的parent，各32768文件。每次同步和全量校验均在API计时外，不把API返回称为持久吞吐。没有perf、trace、第二组基准或Go测试并行；筛选期间写过一份小型审查补充收据，不宣称宿主完全无其他写入。

## 全部固定窗口及门槛

| 顺序 | 版本 | 布局 | API秒 | GETATTR增量 | helper CPU秒 | daemon CPU秒 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 0 | baseline | shared | 26.649280082 | 666502 | 10.268609 | 36.16 |
| 1 | candidate | shared | 28.002136816 | 654970 | 10.494161 | 36.20 |
| 2 | candidate | split | 15.347792542 | 524272 | 10.005466 | 37.24 |
| 3 | baseline | split | 17.583490663 | 1047351 | 11.361960 | 42.47 |
| 4 | baseline | split | 17.778571344 | 1047682 | 11.288824 | 43.07 |
| 5 | candidate | split | 15.399301682 | 524272 | 10.137002 | 38.66 |
| 6 | candidate | shared | 26.864662683 | 646890 | 10.280502 | 36.45 |
| 7 | baseline | shared | 26.529650579 | 671709 | 10.266946 | 35.42 |

LOOKUP每窗均524288。helper CPU为RUSAGE_SELF，daemon为全进程 `/proc` tick差分；与API相邻但并非精确API CPU，不能从CPU差直接归因单锁或指令。

| 轮次/布局 | 吞吐变化 | GETATTR减少 | 混合CPU/操作变化 | 配对门槛 |
| --- | ---: | ---: | ---: | --- |
| 0 shared | −4.831262496% | 1.730227366% | +0.571957691% | 失败 |
| 0 split | +14.566903448% | 49.943046791% | −12.235285507% | 通过 |
| 1 shared | −1.247036332% | 3.694903597% | +2.284144797% | 通过 |
| 1 split | +15.450503608% | 49.958861563% | −10.231681980% | 通过 |

[执行前计划](/data1/compactfs-getattr-scope-y0cnty9j/screen-plan.json)要求：资格全部通过、八窗各至少5秒、split每对吞吐至少提高3%且GETATTR至少减少25%、shared每对吞吐回退不超过3%。八窗均超过15秒，只有首shared配对越线。即使split有收益，也不调整shared门槛或仅以平均值采用；筛选通过本来仍须另做至少三轮的baseline/candidate/XFS完整验证。

## 正确性与资源

同一baseline兼容测试在原版实际编译后因无关GETATTR的TTL为零失败，候选通过。14个重点叶子覆盖协议NodeID与Attr.Ino不同、stripe碰撞、提交前/旧回复、重叠CREATE、generic Setattr/WRITE、通知EIO/ENOSYS的区间平衡、ENOENT及自定义Access回退。既有Lookup/PLUS全局规则另验。

新增真实内核late-wire测试必须使用具体core的scoped分支：在整个raw包装之外暂停已获长TTL的parent GETATTR，通过内核完成CREATE，再释放旧回复，普通fstat须与core一致。独占dup FD由查询线程关闭，先释放gate/join查询、关FD和卸载join，再关闭借用core，三引擎普通/race共6叶均通过。不能以wrapper回退分支、强制新查询或仅内层epoch测试代替此窗口。

- 相关普通/race各137 PASS、26 SKIP、0 FAIL。
- 候选全仓2207 PASS、28 SKIP、0 FAIL；全仓vet和纯Go构建成功。这不抹去此前前台trace报告中的codec取消测试失败，也不宣称修复了该并发问题。
- 真实内核相关78 PASS、0 SKIP；新增scoped内核race另3 PASS、0 SKIP。不是完整xfstests。
- runner模拟16项通过；共同helper保留此前普通/race各20项资格，没有重复测试。四窗小验证共1024次创建、8普通代、32条命令通过。

正式八窗共4194304次创建、0错误。seed严格同步4个目录，创建后同步全部16个parent及job/work/root共19个目录，包含shared空parent。完整成员、字段、普通/FORCE_SYNC/Info及前缀digest校验后，普通卸载并新进程打开原卷，无reseed重验。

16个代均ordinary umount + stockWait + processwait0，不冒称显式ServeDone；64条helper命令、128份stdout/stderr日志、1554项输入及另2份生产文件绑定通过。自有PID/SID/socket/mount均已清空，生产二进制/配置SHA及 `/cpfs`、`/mnt/model` 原始挂载行不变。实验schema7新卷没有打开生产schema6卷。

两份独立预审收据在ready-screen封存后才写完，单独补充绑定，未修改冻结输入。独立终态447项、指标/日志逐项复核均通过；没有重新遍历dataset或运行第二次采样。

## 证据入口

- [资格与全仓日志](/data1/compactfs-getattr-scope-y0cnty9j/qa/source-01/receipt.json)、[baseline RED](/data1/compactfs-getattr-scope-y0cnty9j/qa/baseline-red-early-01/receipt.json)、[预审补充](/data1/compactfs-getattr-scope-y0cnty9j/pre-screen-audit-addendum.json)。
- [正式八窗](/data1/compactfs-getattr-scope-y0cnty9j/screen-run/results.json)：SHA `93e8b38a95ce463b958f8303e4fd99553d8b11b646342d49bb38d191d8a5ef5e`；[实际退出](/data1/compactfs-getattr-scope-y0cnty9j/screen-outer.json)。
- [独立终态](/data1/compactfs-getattr-scope-y0cnty9j/qa/screen-independent.json)：SHA `d250a23555a6910bdc19f05cccc674ff8735afad4a28e59daef4c60c26d6940b`。
- [独立算术](/data1/compactfs-getattr-scope-y0cnty9j/qa/screen-metrics-independent.json)：SHA `c06e70b307b0dfc5314a195b7b89a3c3afb7a11146a9fad8460b824ff12bd6fc`。
