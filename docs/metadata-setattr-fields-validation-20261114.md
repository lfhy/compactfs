# Setattr 可选字段分配验证（2026-11-14）

**候选拒绝，不合入主线 node.go。** 分配微筛与八窗 screen 通过，但正式P1两对均回退，配对速率比中位低于预设1.0；screen正结果不能覆盖formal失败。主线仅保留两个共同测试/基准文件，未部署，整体XFS目标仍未达。
逐行数据、全部配对及实际 artifact SHA 见[JSON](metadata-setattr-fields-validation-20261114.json)。完整12个正式窗、四个C/B与四个C/X配对全部保留，不替换或补采。

## 修改与所有权

`Node.Setattr` 唯一运行时修改是把 Mode/UID/GID/ModTime/AccessTime 的取址副本声明移入字段存在的分支；不取址外层 if-init 返回值，避免缺省字段仍产生逃逸对象。Size 原已有分支内副本，保持原样。没有池、跨请求复用、公共 API、core/meta、队列或持久格式变更。
字段缺省仍为 nil；权限掩码、固定 UID/GID 的 EPERM、大小溢出先报 EFBIG、原错误顺序及 RequestErrno 不变。两个 NOW 仍共享同一个 UTC 取时，显式时间不改；cache/fence/TTL、确认及取消边界不变。
两树逐字相同的共同测试各13叶：保留原指针跨后续 callback/复用并清空输入、8种缺省与显式零、双 NOW 同值及后续稳定、溢出和固定属主拒绝时不调用 Access。捕获测试保留原指针而非深拷贝；基准另用不存请求、不加锁的不可变 Access mock，只跑真实 Node.Setattr。

## 版本、条件与资格

基线 `23b338b05bf0d58171549133d05d1c739f54430c`；baseline ELF `f217eae37d810d26b8a4ee5d456031337010d8715fb3e66cebaac855335f78e2`，candidate ELF `3174d51d9a389facafae485fe46be5c80f9a87a409d86225a658652441b26943`。两侧各385运行时输入，仅 node.go 不同，1540代码及1551/1554阶段清单分别绑定；不把调用方 source-id 当作内嵌 VCS 证明。
外部候选相关普通159 PASS/26 SKIP、race159/26；全仓2229/28，均0 FAIL；vet及两产品构建成功。共同13叶在两侧均实际通过，已包含于候选相关/全仓数量，不能重复相加。kernel02普通和race各31 PASS、0 SKIP/FAIL，来自5组既有真实内核回归；不是完整 xfstests。Python runner18项 mock 单独通过。这些是候选资格，不是最终主线仅测试文件集成的QA。
kernel01 在两引擎 MountedPermissions 的 created 路径失败，原日志保留。基线只变自有 TMPDIR 权限、各一次：0700两引擎失败，0711两引擎通过，支持父目录无法 traverse 的环境原因；kernel02使用0711和同一Go源后通过，不改写首失败。
quality01 最初留下普通 stale.sock 文件和 devices目录/lock，原收据 TMPDIR_absent=false 保留。确认无活 Unix 注册/子挂载后，另有 quality-temp-cleanup 收据记录只清本次残留；不能称原脚本已全清。
本机 Linux6.12/Go1.26、同一/data1 XFS，CPU0–7/GOMAXPROCS8；仅共同 helper/seed 使用 asyncpreemptoff=1，daemon/default GC不变。native raw4MiB、worker4/read4、32MiB读缓存、queue32、backend同步，无history/staging/writeback/backup，exclusive本地缓存与默认PLUS保持原设置。

## 六项 RAM 微基准

两版本各一个进程、每格300ms/count3，共36行。预设只核 mode-only 至少减少48B/2次分配，其他格B/alloc不增；ns/op完整报告但不是采用门槛，不能换算FUSE吞吐。

| 场景 | ns/op B→C | B/op B→C | alloc/op B→C |
| --- | ---: | ---: | ---: |
| NOW-times | 280.8→244.5 | 60→48 | 5→2 |
| UIDGID | 138.7→72.85 | 60→8 | 5→2 |
| explicit-times | 141.6→106.9 | 60→48 | 5→2 |
| full | 163→165.8 | 72→72 | 6→6 |
| mode-only | 139.8→65.22 | 60→4 | 5→1 |
| none | 137.1→56.68 | 60→0 | 5→0 |

分配门槛通过；full 的中位163→165.8ns回退原样保留，其72B/6alloc保持不变。

## 真实挂载资格与 screen

四个小资格窗各256文件×2pass，共2048次成功、0错，8普通代、28命令/56日志；只验证功能，短窗不当性能。八个screen窗各100000×16pass，共12800000次成功、0错，16普通代、56命令/112日志，最短7.159610256秒。
每窗全量预检并准备路径/worker后执行固定完整pass；每项仅一次raw chmod，不重放失败。seed与末尾各同步job/wide/root三个目录，均在API外；随后普通stat先于FORCE_SYNC逐字段核验，普通卸载+stockWait+processwait0后原卷新daemon无reseed复核完整digest。没有显式ServeDone或掉电恢复证明。

helper在API计时结束后先完成全量final字段验证，返回runner后才开始terminal_sync；验证期间后台native可能已排空，XFS也可能已写回。sync秒数只是随后fsync调用耗时，不是API结束至持久化的完整尾延迟，不能把API+sync相加称为持久吞吐。

| 窗口 | 版本/P | API秒 | helper CPU秒 | daemon CPU秒 |
| --- | --- | ---: | ---: | ---: |
| 0 | B/P1 | 23.369785561 | 5.415497 | 25.50 |
| 1 | C/P1 | 23.092087145 | 5.366039 | 25.60 |
| 2 | C/P16 | 7.159610256 | 8.392437 | 20.92 |
| 3 | B/P16 | 7.258547522 | 8.462251 | 21.37 |
| 4 | B/P16 | 7.256935505 | 8.472354 | 21.38 |
| 5 | C/P16 | 7.162011021 | 8.451814 | 21.16 |
| 6 | C/P1 | 22.876209449 | 5.331541 | 25.77 |
| 7 | B/P1 | 23.422104295 | 5.374114 | 25.91 |

| P/轮 | C/B吞吐变化 | mixed CPU/操作变化 |
| --- | ---: | ---: |
| P1/1 | +1.202569583% | +0.163484352% |
| P16/1 | +1.381880612% | -1.742456511% |
| P16/2 | +1.325388689% | -0.805765602% |
| P1/2 | +2.386299388% | -0.583596518% |

P1/P16配对速率比中位分别为1.017944344851/1.013536346505。原screen预设所有窗≥5s、每对C/B≥0.97且每P两对中位≥1.01，均通过；八窗和四对全部保留。
helper CPU是RUSAGE_SELF，daemon是整个进程/proc tick差分，邻接API但范围并不精确相同，mixed值不是纯API CPU或某锁归因。本轮没有profile；小资格的tick量化尤重。
已有GETATTR/GETXATTR/LOOKUP/OPENDIR/READDIR/READDIRPLUS六项计数的API增量均0，**该观察器没有SETATTR计数**；不能据此声称chmod未进入FUSE或请求数减少。

## 同轮 XFS 正式结果与拒绝决定

采前独立计划为B/C/X、P1/P16、两轮反转配对顺序共12窗，各100000×32pass，3840万次成功、0错。16→32仅在正式采样前按历史XFS速度调整，source-only原稿保留；screen16pass及≥5s不变。所有native≥5s，XFS独立≥1s，P16两个XFS窗低于5s，明确为短窗。没有增N、替换、补采或修改门槛。
XFS只用/data1新owned目录，无daemon/socket，不挂卸宿主卷。seed后及API后分别逐个核验并fsync全部100000普通空文件，再fsync三个目录；目录fsync不代替子inode持久化。native保持SyncMetadata边界。XFS新helper/新FD复核同卷，不称冷缓存或等同native重挂；不dropcache。下表sync秒数仅为随后调用耗时，含义受前述验证间隔限制。

| 窗口 | 轮/版本/P | API秒 | terminal sync秒 | short <5s |
| --- | --- | ---: | ---: | --- |
| 0 | 1/B/P1 | 45.249206339 | 0.000165115 | 否 |
| 1 | 1/C/P1 | 46.055678849 | 0.000162431 | 否 |
| 2 | 1/X/P1 | 7.389997457 | 0.498745169 | 否 |
| 3 | 1/X/P16 | 1.181253943 | 0.503122881 | 是 |
| 4 | 1/C/P16 | 14.355882557 | 0.000167929 | 否 |
| 5 | 1/B/P16 | 14.503587668 | 0.000184125 | 否 |
| 6 | 2/B/P16 | 14.495726246 | 0.000184097 | 否 |
| 7 | 2/C/P16 | 14.375010372 | 0.000178311 | 否 |
| 8 | 2/X/P16 | 1.189454875 | 0.490834395 | 是 |
| 9 | 2/X/P1 | 7.227256465 | 0.503591909 | 否 |
| 10 | 2/C/P1 | 45.615384175 | 0.000172193 | 否 |
| 11 | 2/B/P1 | 45.251458711 | 0.000174270 | 否 |

| P/轮 | C/B吞吐变化 | mixed CPU/操作变化 | XFS/C吞吐倍数 |
| --- | ---: | ---: | ---: |
| P1/1 | -1.751081582% | -5.880132956% | 6.232164370× |
| P1/2 | -0.797812998% | -7.226604342% | 6.311576792× |
| P16/1 | +1.028882135% | -1.818176328% | 12.153087524× |
| P16/2 | +0.839761996% | -1.746436251% | 12.085376818× |

正式预设每对C/B≥0.97、每P两对速率比中位≥1.0。逐对均未越过3%回退限，但P1两对−1.751081582%/−0.797812998%，配对中位0.987255527098（−1.274447290%）低于1.0，**formal gate失败，候选拒绝**。P16中位1.009343220656不改变决定；CPU只报告，没有额外CPU门槛。
正式终态外层exit0/PID消失；完整字段、普通/强制属性、fresh无reseed及全部守卫通过。正式7项Python mock通过，1651输入绑定、16个native普通代与4个XFS新目录、168个stdout/stderr日志hash及16个daemon日志已核；2386项artifact检查0不符。完成与正确性通过不等于采用门槛通过。

## 主线与证据边界

主代理明确拒绝候选node.go，主线只保留两份共同测试/基准。候选资格与主线QA分开：主线全仓2229 PASS/28 SKIP、相关race159/26，均0 FAIL，vet/build exit0；实际外层exit0与SID清理另核，最终ELF仍为baseline f217eae37d810d26b8a4ee5d456031337010d8715fb3e66cebaac855335f78e2。
主线原QA收据也如实保留TMPDIR_removed=false及三个owned残留路径；另有review确认无活Unix注册/子挂载/子进程后，仅清该owned目录并核最终absent。没有改写原收据或把候选fullQA代替最终主线QA。
已有QA、小资格、screen及formal绑定源码/ELF/日志，生产二进制/配置及/cpfs、/mnt/model挂载未变，owned进程/SID/socket/mount均已清。检查者也参与测试/runner编写，独立性仅指另一次原始artifact/公式复核。
两轮结果不能证明统计显著性、稳定P16增益或所有缓存状态；XFS P16短窗仍满足采前1秒门槛，差距只描述本次几何/语义。微基准分配减少、screen正结果和正式CPU减少均不推翻正式回退，也不代表整体XFS目标完成。

主线仅测试文件集成的独立终态收据已绑定JSON；未采用候选运行时代码。
