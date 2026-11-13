# Native lastPut 候选：不采用（2026-11-13）

单槽延迟Put在V1准备微基准中减少重复父目录树更新，但V2真实FUSE删除未通过采用门槛：P1/P16吞吐配对中位为−0.08520%/+0.86552%，轮次符号混合；同轮XFS仍快约2.65798/2.17303倍。不合入候选，不改变主线运行时代码，不追加profile、样本或补跑。[机器报告](metadata-native-lastput-validation-20261113.json)保留十组微基准、18行正式结果、全部配对/CPU及冻结引用。

## 两个候选版本与微筛

候选只推迟prepare attempt内最后一个Put的AVL更新，仍逐次clone值并保留原WAL操作、预算和事务边界；Get读取槽，迭代先物化再冻结，失败重试丢弃整次准备。不改变WAL/schema、队列或Sync确认。

V1基于3556084隔离源码，保留内部直接Tx测试使用的立即模式，prepare启用延迟槽。六个新进程AB/BA/AB、相同十组benchmark源码，每组1秒，CPU0–7/GOMAXPROCS8。以下只属V1，不代表V2：

| 准备形状 | baseline→V1 ns/group中位数 | 三轮时间变化 | 配对中位 |
| --- | ---: | --- | ---: |
| 4 callbacks，三op unlink | 10,691→9,483 | −11.36% / −10.50% / −11.37% | −11.36% |
| 16 callbacks，三op unlink | 29,475→24,306 | −17.74% / −17.37% / −17.72% | −17.72% |
| 256 callbacks，三op unlink | 382,344→301,870 | −20.75% / −21.08% / −21.08% | −21.08% |
| 256 callbacks，不同key单Put | 152,785→155,500 | +2.23% / +1.73% / +1.77% | +1.77% |

V1每个单callback控制均增加48 B/group，分配次数不变，Tx由64增至112 B，不能用重复父key大组收益隐藏这项成本。它只通过前期微筛。seed、预编码和完整旧/新值校验不计时；队列、WAL编码/I/O、fsync和FUSE均不在此范围。一次离线derive格式化错误原样留存，非benchmark失败；六进程均exit0，原结果未改。

V2去掉立即模式，所有nativeWriteTx均延迟Put；内部物理root/owner断言前才显式物化，direct-node benchmark终点物化计时。新增hot-repeat/distinct-key真实API路径激活私有树后分别注入callback、append、sync失败，未靠逐操作人工物化绕过优化。V2的整仓test/vet/build、相关race、实际挂载普通与race六项检查均通过，757个源码输入前后相同；这些资格不等同性能采用。

## V2同盘真实删除

实际baseline二进制来自干净9284622，其Go/module运行时输入与3556084相同；不是355的干净构建。V2为3556084加冻结补丁的隔离修改版本，不冒称干净release。native、4MiB chunk/raw配置、十万项稳定base，每例新建30万空文件；同一CPFS卷普通关闭后切换版本，与同/data1、等路径长度XFS比较。CPU0–7/GOMAXPROCS8、P1/P16各三轮，helper-only asyncpreemptoff=1一致，daemon不变。

| 并发 | baseline ops/s中位数 | V2 ops/s中位数 | XFS ops/s中位数 | 三轮V2/B变化 | 配对中位 | XFS/V2配对中位 |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| 1 | 33,943.95 | 33,996.01 | 90,360.70 | +0.4352% / −0.5993% / −0.0852% | −0.08520% | 2.65798× |
| 16 | 29,452.93 | 29,707.85 | 64,556.18 | −1.8522% / +6.6566% / +0.8655% | +0.86552% | 2.17303× |

门槛要求一个并发每轮提升≥3%，另一个并发每轮不低于−3%，各并发混合CPU/op配对中位增幅≤10%，且时长/正确性/同步/重开/清理均通过。本次吞吐失败、CPU及资格通过。混合CPU/op三轮变化：P1 −4.3712%/+3.8162%/+0.7911%，P16 +3.1301%/−2.8729%/−5.9751%。helper是API邻接CPU，daemon是更宽observer窗口并有tick粒度，二者相加不是精确API CPU，不作因果profile。

18例一次完成，540万次单次unlink全部成功、0错误，最短API为3.30549秒，无短窗。prepare/preflight、API、真实目录fsync、全量postcheck、关闭和新daemon重开分列；prepare时间含校验。CPFS目录fsync到达SyncMetadata→Engine.Sync，XFS只重开自有目录而非重挂宿主文件系统；验证CPFS挂载为rw，仅做验证工作。13代daemon均普通卸载、wait=0；777项冻结绑定、生产文件/挂载及自有PID/socket/mount守卫通过。六项FUSE计数不含UNLINK及内部Lookup，不能把它们当完整请求计数。

原V1/V2源码和raw均保留；三个配对不证明统计显著性、数学上限或整体达到XFS。前期[prepare暂存复用](metadata-native-prepare-validation-20261113.md)是另一已完成步骤，不能将其数字混入本候选。

证据根：`/data1/compactfs-native-lastput-micro-limlnqiy` 与 `/data1/compactfs-native-lastput-v2-formal-5njs7yr2`。V1 raw SHA `9864077fc260dcb5c70aebf3d20b54731ba2513c6b114ed7efea6b37f1277e4e`；V2 raw SHA `e195890dc91c5b63419d80acdd57ae561be8366f548009a0f46b2ec25babbe3e`。补丁、六项检查、ELF、source freeze及清理receipt完整SHA见JSON。
