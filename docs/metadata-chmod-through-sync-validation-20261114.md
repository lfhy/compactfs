# 当前 native / XFS chmod：API 至同步验证（2026-11-14）

固定32例全部完成、2.048亿次chmod零错，当前native仍与XFS有明显差距；本轮只量化未改运行时的差距，没有新优化、采用或部署，整体XFS目标未达。[配对JSON](metadata-chmod-through-sync-validation-20261114.json)保留全部32行、四组精确中位数、16配对、计数与证据SHA。

产品ELF为 `f217eae37d810d26b8a4ee5d456031337010d8715fb3e66cebaac855335f78e2`，runtime基线 `92a59dcfea2b`；主树 `3953e278621f` 是R14文档提交，777个Go文件加go.mod/go.sum共779输入与baseline逐字相同。helper为 `25c4478d0f26da61fe59081b320e86bb12c55381ef29fd7ec788518e55fc0f66`。原scratch候选仍拒绝，未构建候选产品或用于本轮。

每例独立seed100k空文件；hot1024固定6250遍，wide100000固定64遍，均640万次chmod。四轴各四对，顺序N/X、X/N、X/N、N/X，共32例；320万seed创建另计。16个native卷各普通关闭/原卷fresh重开两代，共32代；XFS16次fresh均为新helper/FD，不是remount。最短API窗1.852133105s，全部超过采前1s要求，没有改N、补采或替换。

下表为**每侧四样本elapsed组中位数之比** native/XFS，不是配对比值中位；大于1表示native耗时更长。API和连续API→Sync分开。

| 轴 | API中位 native / XFS，秒 | API耗时比 | API→Sync中位 native / XFS，秒 | 连续耗时比 |
| --- | ---: | ---: | ---: | ---: |
| hot P1 | 85.280046 / 9.280313 | 9.189350 | 85.280231 / 9.283836 | 9.185883 |
| hot P16 | 26.932495 / 1.868046 | 14.417472 | 26.932852 / 1.871499 | 14.391062 |
| wide P1 | 91.038947 / 14.242062 | 6.392259 | 91.039158 / 14.635341 | 6.220501 |
| wide P16 | 29.036560 / 2.312440 | 12.556678 | 29.036920 / 2.707876 | 10.723136 |

独立rate组中位如下；四样本时median(rate)不等于1/median(elapsed)，不能用倒数替换。

| 轴 | API rate中位 native / XFS，ops/s | API→Sync rate中位 native / XFS，ops/s |
| --- | ---: | ---: |
| hot P1 | 75046.87 / 689633.50 | 75046.70 / 689371.78 |
| hot P16 | 237637.27 / 3426062.58 | 237634.11 / 3419742.65 |
| wide P1 | 70300.20 / 449374.21 | 70300.04 / 437298.97 |
| wide P16 | 220413.97 / 2767639.82 | 220411.25 / 2363482.78 |

全部16个配对的 native/XFS 耗时比，单元格为 API / API→Sync；逐对rate比及精确有理数在JSON保留。

| 轴 | 第1对 | 第2对 | 第3对 | 第4对 |
| --- | ---: | ---: | ---: | ---: |
| hot P1 | 9.295969 / 9.292394 | 9.163292 / 9.159772 | 9.205163 / 9.201759 | 9.224279 / 9.220833 |
| hot P16 | 14.278085 / 14.250512 | 14.277234 / 14.250117 | 14.527414 / 14.501750 | 15.176059 / 15.147430 |
| wide P1 | 6.363362 / 6.191221 | 6.372854 / 6.202783 | 6.497195 / 6.318837 | 6.037185 / 5.878794 |
| wide P16 | 12.596609 / 10.724880 | 12.518983 / 10.706977 | 12.594362 / 10.710347 | 13.091136 / 11.188680 |

两侧seed都在API前完整同步。workers parked、全量预验/前观察后放行；固定遍数结束、全部join后立即同步，无校验或observer插入。API→Sync是一段连续monotonic时间，完整字段验证、预开目录FD close与fresh重开在同步后、计时外。

native同步预开 `d000000→wide→挂载根` 三目录，由本产品触发 `SyncMetadata→own DB/engine Sync`。XFS逐个修改target执行open/fstat身份校验/fsync/close，再同步三个目录；这些逐文件操作全计入terminal与API→Sync。**逻辑确认范围对应，调用策略和成本不同**，不能称相同syscall策略、逐次同步API或掉电证明。native普通umount+stockWait+processwait0后原卷重开，无显式ServeDone观测；XFS不卸载宿主文件系统。

每例核全部100k精确成员和normal Lstat→FORCE_SYNC的inode、size、nlink、type/mode、uid/gid、atime/mtime/ctime。hot未触及98976文件全字段不变；target最终ctime不回退且位于API realtime±实测coarse分辨率。完整file digest跨代一致，排除remount可变st_dev，同代仍检查dev；digest不覆盖全部目录属性。

初始host记录为Linux `6.12.0-211.73.1.el10_2.x86_64` / Xeon Gold6336Y；此前只读Go VERSION为go1.26.0，非本轮新增采前工具链快照，执行身份由上述ELF固定。`/data1` XFS位于`/dev/nvme3n1`，native noatime/宿主XFS relatime差异保留。CPU0–7/GOMAXPROCS8，默认daemon GC/runtime；只有helper/seed为 `GODEBUG=asyncpreemptoff=1`。native raw4MiB、workers4/read4、read-cache32MiB、queue32、backend sync、无writeback/metadata backup，kernel metadata cache与cached/write-through保留。无profile、forced GC、drop-cache或并发测试。

CPU是相邻helper RUSAGE和daemon ticks的mixed范围，含同步/观察，XFS只有helper；JSON逐行保留，不能做精确API CPU或锁/等待归因。16个native窗的六项metadata读计数增量均为0；没有SETATTR counter，不能以API成功数推wire请求数。

资格另计：两次纯Go构建、四例400k seed/404096次chmod零错、4native普通代/2XFS fresh，独立9205项检查通过；root实见prepare42623与qualification75115均exit0。正式root实见session43001 exit0；V2独立checker唯一实际PID/SID1868386 exit0，8125检查/0 mismatch，核32例、16配对及544份日志，未二次遍历数据集。独立指runner作者对artifact与代数复算，不是第三方重跑。

正式前固定计划/源1823项、ready1826绑定；checker实现于运行中用既有资格schema核实后封存，V2只把外层sync结束时间等于内层改为不早于内层，无正式V1执行或协议/门槛改动。source-ready一次PosixPath序列化失败原件保留，修正后未重跑工作负载。

终态资源V2核290个记录PID、178个SID、16个socket/挂载、32个tmp路径均清空或按协议为空，保护生产二进制/配置与`/cpfs`、`/mnt/model`、`/data1`原mount行未变。32个owned已关闭数据集/卷保留供审计。首资源收据把777Go+2module误判为777总输入，失败原件保留；V2只纠正计数，779项字节原已全同，无源修改/负载重跑。 178为资源V2收集到的SID子集，不是本轮全部唯一SID总数；全部case/helper会话清理由独立checker按`owned_session_id`或`sid`另核。

原始正式结果SHA `47ae1ade5e736afd2b7cbb7ddd4b33f2a96f03457aaccc45fffcfe23c21213a5`，独立review SHA `04ce5cdad2e90937981d32532f8a1906133787c4a08d3a2740270089614563ba`。完整case路径、原日志/字段/digest链、outer实际退出和资源证据见JSON；没有新产品、完整xfstests、生产更新或整体目标达标结论。
