# 当前 CREATE 分配归因（2026-11-13）

当前 `7bf3f5d` 的真实 FUSE 样本完成 262,144 次创建、目录同步和两代完整校验，零创建错误。采样差分中，native 树节点的两个分配点占字节的 **26.06%**，批次操作描述符扩容另占 **6.85%**。下一步针对这些分配验证独立候选；这份诊断没有测出吞吐收益，XFS 优化目标仍未达到。原始摘要见[配对 JSON](metadata-create-allocation-profile-20261113.json)。

## 条件和采集边界

使用现有 96 CPU Xeon 6336Y / Linux 6.12 主机，在 `/data1` 原生 XFS 上建立独立 native 卷；100,000 个基准空文件与新的 `work/j000000` 分开，16 并发各名字只进行一次独占 Open 和一次 Close，不重放。进程固定 CPU 0–7、GOMAXPROCS=8，纯 Go 1.26 构建；raw/4MiB、local worker、写/读 worker 各4、读缓存32MiB、队列32、backend sync、无 history/staging/writeback/backup，启用本地内核元数据缓存。空文件没有数据对象或压缩工作。

产品来自干净 `7bf3f5d20d94ff14e0599360786b5082295b2968`，760 个 Go/module 输入逐一绑定；ELF SHA-256 为 `c92251ef94040cbfc6164a782b808f9e82cf222b0b5d58ad8c1095387666e7f3`。相对此前已采用 Errno 优化的存储路径，此步仅在 [fs/stat](../fs/stat/README.md) 私有 Unix socket 增加标准 heap/allocs handler，不改变挂载参数或元数据确认方式。

完整预检、创建目录及 workers 就绪后，在 API 放行前同步读取 `heap?gc=1&debug=0`；全部工作结束、API 计时停止并发布原始计数后，再同步取得后快照，之后才运行目录 fsync 和全量校验。每次请求额外执行一次 GC，保留默认 GOGC/GOMEMLIMIT/MemProfileRate；两份实际 profile 的 period 都是 524,288 bytes。离线以同一 ELF 和 `-base before` 分别选择 **alloc_space / alloc_objects**，不是 heap 默认的 inuse 指标，也不是把进程启动以来累计值当本段成本。

这两次显式 GC 会影响对象池和 GC 状态；差分包含前快照的编码、诊断请求及后台尾部，且后快照早于终端 Sync，不能保证覆盖所有异步持久化工作。helper API 时钟排除采集，保留的 daemon CPU 观察则包含两次采集，不能解释为同范围纯 API CPU。这组数据是采样估计，既非精确逐操作分配，也不用于自然 GC、吞吐、持久吞吐或跨版本 XFS 速度比较。

## 分配热点

四列 raw profile 的累计相减与 `pprof -base` 总计一致：**2,321,919,315 bytes、36,748,043 objects**。下表为互不重叠的分配点 self；inclusive 调用栈不能与子节点相加。

| 分配点 | 采样估计字节 | 全部字节比例 | 解释 |
| --- | ---: | ---: | --- |
| `nativeMake`，native_tree.go:41 | 305,154,240 | 13.14% | functional COW 及新节点 |
| `nativeTreeOwner.own`，native_tree.go:160 | 299,911,040 | 12.92% | 未属本 attempt 的节点复制 |
| `prepareUpdates` 的 batch.ops append，native_queue.go:183 | 159,029,455 | 6.85% | 批次描述符 slice 扩容 |

前两点共 605,065,280 bytes / 9,454,050 objects，分别占字节 **26.058842%**、对象 **25.726676%**。`prepareUpdates` 整个函数 self 为167,418,479 bytes，inclusive 为893,600,971 bytes（38.49%），后者已含树和值，不再累计。core Open、FUSE Node、传输闭包和 SDK 身份表也有分配；本次未证明 GC 等待、队列反压或某个锁占据同样比例的 wall time。

源码显示：private owner 的前四次修改走 functional COW，计数覆盖整个 prepare attempt，不是每个 callback；一次空文件 CREATE 通常3条 Put 再推进 allocator，第4条不是无条件发生。已知多 callback 的 attempt 可考虑提前取得私有代数，同时保留单 callback 的现有路径。`nativePut` inclusive 约281.56MB（12.13%）更接近这个候选的目标范围；首份已发布路径的复制及新叶不能全部消除，不能把26.06%当可省比例或提速上限。此处仍是待验证假设，尚未修改树算法或回收、冻结及重试边界；不会重新采用此前使小事务变慢的无条件 private owner。

## 正确性、复核与保留记录

实际 attempted/created/closed/succeeded 均为262,144，errors/open_errors/close_errors/uncertain 均为0。采集完成后目录 fsync、基准与 job 全量目录/Info/普通及 FORCE_SYNC 字段检查通过；普通卸载后启动新 daemon、不重新 seed，完整 digest 一致。两代均普通 umount=0、daemon wait=0，自有进程、会话、socket 与挂载清空；使用既有 stock Wait 生命周期，没有另加 ServeDone hook。`/cpfs`、`/mnt/model` 原始 mountinfo 与产品/配置文件哈希保持一致，未部署产品。

诊断端点普通/race各9叶通过；相关 core/export/cmd 普通回归746叶通过、27叶按默认条件跳过，全仓 vet 与纯Go构建通过。外部采集工具普通/race各29叶、执行器9项检查通过；这不是完整 xfstests 或新的性能矩阵。实际只有一例创建窗口、两份快照、两代 daemon、7条工具/统计命令及16份日志；计数不包含准备阶段的10万次创建。

原始根目录为 `/data1/compactfs-create-alloc-9g37r2fu`。`ready.json` 绑定790项输入，`run/results.json` 保留所有原始耗时/CPU/计数与关闭凭据，`offline/` 保留标准 pprof 命令及输出。首次工具准备因父进程已创建日志目录而退出，尚未调用 Go；复用该自有目录后普通/race/build首次通过。首次行级 pprof 命令虽exit0，正文报 trimpath 源文件查找失败；保留该输出，补充 `-trim_path github.com/lfhy/compactfs/ -source_path .../tree` 后离线定位成功，没有重跑创建或采样。完整来源、独立复核和文件摘要由配对 JSON 关联。

独立检查器直接解码 gzip/protobuf，1980 项证据核对通过，四列差值、函数归属及来源/资源守卫一致。检查器首版曾因百分比文本与 mountinfo 编码格式误读报告3项不匹配；修正时覆盖了首版，完整原始脚本和 JSON 未保留。该记录缺口见 `independent-history.json`，逆向重建文件明确不当作原始快照；最终脚本与收据分别绑定，未重跑 Go、挂载、创建或采样。
