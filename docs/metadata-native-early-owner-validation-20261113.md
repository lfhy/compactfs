# 多回调元数据提前复用：2026-11-13 验证

本轮不采用运行时改动。RAM 准备阶段通过预设门槛；真实 FUSE 结果与全部负向配对见下表。整体 XFS 性能目标仍未达到，未更新生产挂载。详细输入、配对和 SHA 见[机器报告](metadata-native-early-owner-validation-20261113.json)。

## 修改与所有权

候选只在 `prepareUpdates` 已知有多个回调时，提前领取进程唯一 owner 代数，让尚未发布的树路径从首次修改开始复用。单回调保留前四次 functional COW。Range/ForEach/Buckets 仍先冻结并丢弃代数；失败从已发布根重做整个 attempt，耗尽回退 COW。WAL、frame、队列、取消及 fsync 确认边界不变，FUSE/Afero/blk 共用此引擎，无新配置或依赖。

两树基于 `164c379d6d843c4865e3f19f365cc113409c2485`，各 762 个 Go/module 输入，运行时只差 `native_queue.go`；共同测试和基准相同。Tx/owner 只属于未发布的准备 attempt，frame 保持独立记录和值；没有新增 FD、goroutine 或跨 attempt 的池。产品为纯 Go、GOWORK=off、Go1.26、`-trimpath -buildvcs=false`，按冻结源和实际 ELF 绑定，不称测量时已有干净候选提交。

## RAM 准备筛选

六进程 B C C B B C；每进程完整12项，350ms/cell、CPU0–7、GMAX8、默认 GC。实际捕获 Namespace 创建回调，分别保留3Put与4Put的 allocator Get/高水位分支；fixture/编码/全键/原根/frame操作核对在时钟外。以下耗时为整组准备，不含队列、WAL、fsync、FUSE。

| 形状 | 回调数 | 配对耗时变化中位 | B/op差 | allocs/op差 |
| --- | ---: | ---: | ---: | ---: |
| create-three-puts | 1 | +1.17647% | -1 | 0 |
| create-four-puts | 1 | +0.09568% | 0 | 0 |
| create-three-puts | 2 | -33.93547% | -4672 | -73 |
| create-four-puts | 2 | -30.17021% | -4800 | -75 |
| create-three-puts | 4 | -23.25185% | -4736 | -74 |
| create-four-puts | 4 | -20.20530% | -4800 | -75 |
| create-three-puts | 16 | -8.15453% | -4736 | -74 |
| create-four-puts | 16 | -6.71972% | -4800 | -75 |
| sync-single-put | 1 | -0.30257% | 0 | 0 |
| random-single-put | 16 | -2.99432% | -1600 | -25 |
| empty-callback | 16 | +0.88455% | 0 | 0 |
| range-freeze-then-put | 4 | +0.00000% | 0 | 0 |

六项多回调 CREATE 要求耗时中位至少下降3%，另外六项控制回退不超过5%；全部要求B/op、allocs/op配对中位不增加。12项均通过。单条3Put约+1.18%、单条4Put约+0.10%及全部控制/负对保留；不换算成FUSE收益。

## 真实挂载与 XFS

一次六组、12窗口校准从32768按8秒目标得到共同N=911360；正式固定18组、36窗口。每组十万空文件稳定基集与独立work目录，P1/P16各三轮B/C/XFS；CREATE每名字一次独占创建+关闭，后续同名UNLINK不重试修改。无目标名字negative预热、补样、追参或附加profile。

native/raw4MiB、local workers4/read4、readcache32MiB、queue32、backend sync、无history/staging/writeback/backup；kernelmetadata cache、cachedI/O、default_permissions、noatime、默认PLUS，CPU0–7/GMAX8。helper统一asyncpreemptoff，daemon默认GC。XFS为同/data1的新owned目录，不卸载宿主XFS。

| 操作 | 现版ops/s中位 | 候选ops/s中位 | XFS ops/s中位 | C/B配对变化中位 | mixed CPU/op变化中位 | XFS/C配对中位 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| create-P1 | 18,100.48 | 18,250.49 | 80,624.29 | +0.71400% | -4.02204% | 4.41895× |
| create-P16 | 18,848.86 | 19,544.03 | 69,795.78 | +0.79622% | -2.03703% | 3.57121× |
| unlink-P1 | 33,755.92 | 33,381.27 | 102,588.67 | -1.79355% | -1.82557% | 3.07324× |
| unlink-P16 | 29,592.64 | 29,214.01 | 61,392.13 | -1.27947% | -0.09784% | 2.11987× |

| 操作 | 第1 / 2 / 3轮 C/B吞吐变化 |
| --- | ---: |
| create-P1 | +10.19427% / +0.71400% / +0.44022% |
| create-P16 | +3.68815% / +0.79622% / -0.40559% |
| unlink-P1 | -1.79355% / +2.06239% / -3.17700% |
| unlink-P16 | -0.20543% / -6.91356% / -1.27947% |

共 32,808,960 次 API 成功，0错误；最短窗口 8.706200792 秒。门槛在新校准前固定：P16创建配对中位≥+3%，其他三格≥−2%，每个配对≥−5%，四格mixed CPU/op中位回退≤5%，全部窗口≥5秒及完整性/资源守卫通过。正式门槛结果：未通过。配对中位与组中位数之比分开，三轮不作显著性证明。

## 回归、确认与证据边界

全仓普通2193叶PASS/27skip、相关meta/core/FUSE race1124叶PASS/25skip，vet及两产品构建通过。实际内核选定7组普通/race各93叶PASS、0skip/fail；覆盖创建后读、目录完整性、旧属性晚回复、目录与mmap及失败写入，不称完整xfstests。Python编排15项通过，独立预审无差异。

主工作区仅增加共同CREATE基准和小批次冻结/重试契约测试，原跨回调prefix策略测试保留HEAD原文；实验共同资格树曾将该内部测试改为单回调，这是测试形状差别，未带入主线。集成后普通/race各100叶PASS、0skip/fail，meta vet与产品构建通过；385个运行时Go/module输入与测量基线一致，两树762个全部输入的各自前后SHA保持。主线ELF精确匹配基线 `c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`，明确没有合入提前owner改动。生产及自有进程/挂载守卫再核通过。

API时钟不含准备、目录fsync、全字段后验及跨代重开。每组CREATE后真实Fsyncdir→SyncMetadata→Engine.Sync，普通关闭与fresh daemon完整present/base/digest核对，再执行UNLINK；同步后再换fresh daemon核全部名字缺席和base。目录fsync单独不声称已join所有异步RELEASE；普通关闭用stockWait与进程wait0，不称显式ServeDone。Info校验类型/权限/大小/nlink/uid/gid，normal+FORCE快照供inode/时间digest，仅同case跨代比较。

36个native代普通卸载并进程exit0；198个utility命令exit0，396日志SHA及源/ELF绑定通过。所有自有PID/session/socket/mount清空，生产两文件SHA与/cpfs、/mnt/model原始mountinfo均保持。XFS使用新helper后验，不是宿主重挂。mixed CPU/op包含API邻接helper RUSAGE与daemon进程tick差，保留observer/异步/量化范围；XFS仅helper CPU，不等同mixed CPU。

第一次准备驱动隔离HOME导致依赖下载，0个test事件、0个微基准样本即取消，仅清理自有session；原日志/receipt保留。之后继承原HOME/缓存，全局Go配置未改。共同测试的内部prefix检查在数据前改为单回调内六次修改；跨回调只保留显式冻结的迭代快照，并新增真实失败整次重试契约。公共迭代快照与失败重试契约均保留。

本轮不包含冷盘、数据IO、远端多机、断电或完整xfstests，也不改写此前基线。原始数据位于 `/data1/cpfs-early-owner-fuse-rqi0s_96` 与 `/data1/compactfs-prepare-early-ie15otol`；机器报告保存关键文件路径/SHA及原日志receipt，未提交运行数据或二进制。
