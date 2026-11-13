# 真实 FUSE GMAX 4/8 对照：不采用（2026-11-13）

同一产品ELF只调整daemon GOMAXPROCS，真实卷18例、540万次单次删除全部成功。GMAX4相对8的P1/P16吞吐配对中位为−5.09686%/−8.66547%，六个配对全部负向，未通过门槛。不据此推荐4、修改默认值或继续追参、扩组、profile、补跑。[机器报告](metadata-fuse-gmax-real-validation-20261113.json)保留18行、全部配对、CPU、当轮XFS及冻结引用。

## 条件与结果

两条件均为干净9284622的同一ELF，SHA `faf520fb5956c64f51c538cb17d5f9882fc4785746955c2b62357fa4a8c130eb`；其Go/module运行时输入与3556084相同，不冒称355的干净构建。daemon分别8/4，helper固定8、CPU0–7；无候选代码或依赖补丁。

新建自有/data1卷，native、4MiB chunk/raw、十万项稳定base，每例30万新空文件；同一CPFS卷普通关闭后切换配置，同盘XFS使用等长度路径。history/staging/writeback关闭，独占内核元数据缓存TTL1小时。每名字一次unlink，不重放修改；helper-only asyncpreemptoff=1一致，daemon不变。P1/P16各三轮，P先后1→16/16→1/1→16；P1配置顺序AB/BA/AB，P16为BA/AB/BA，XFS位置逐轮轮换。

| 并发 | G8 ops/s中位数 | G4 ops/s中位数 | XFS ops/s中位数 | 三轮G4/G8吞吐变化 | 配对中位 |
| --- | ---: | ---: | ---: | --- | ---: |
| 1 | 33,607.89 | 31,949.14 | 87,179.87 | −4.9356% / −5.0969% / −5.9339% | −5.09686% |
| 16 | 30,025.24 | 27,436.10 | 63,699.10 | −8.5352% / −8.6655% / −10.2838% | −8.66547% |

门槛要求一个并发每轮提升≥5%、另一个并发每轮不低于−3%，各并发混合CPU/op配对中位增幅≤10%，且正确性/同步/重开/清理/runtime核验全部通过。本次吞吐失败、CPU及资格通过。混合CPU/op三轮变化：P1 −16.4482%/−8.6476%/−15.2803%，P16 −11.3717%/−16.6132%/−14.7753%；配对中位约−15.28%/−14.78%，不抵消吞吐回退。helper是API邻接CPU，daemon是较宽observer窗口且有tick粒度，二者之和不是精确API CPU。XFS/G4当轮配对中位为2.72265/2.32631倍，全部原值见JSON。

## 运行时核验与边界

159次实际runtime读取均通过：G4为78次、G8为81次。仅核对自有direct-child的PID/PPid/starttime、exe inode/SHA与可读映射后，从 `/proc/<pid>/mem` 只读现有ELF符号 `runtime.gomaxprocs@0x29a524c` 的4字节，并再次核对身份。观察在daemon ready及整个helper进程前后，位于helper执行与API时钟之外；没有ptrace、暂停、注入或写内存。

GMAX也使stock配置的maxReaders由8变4，这是源码推导的配置值，不是实测reader/goroutine数量，不能归因为纯scheduler效果。此结果只覆盖该元数据删除负载，不推广到数据/压缩吞吐或全部GMAX配置。

18例一次完成、0错误、无短窗，最短API3.26145秒。prepare/preflight、API、真实目录fsync、全量postcheck、普通关闭和新daemon重开分别记录；prepare含校验。CPFS目录fsync到达SyncMetadata→Engine.Sync，XFS只重开自有目录，不重挂宿主文件系统；验证CPFS挂载为rw，仅作验证。13代均普通卸载、wait=0，16项冻结绑定、生产文件/挂载及自有PID/socket/mount守卫通过。六项FUSE计数不含UNLINK及内部Lookup，不作完整协议请求计数。

本轮是独立新真实卷，不从[旧受污染RAM探索](metadata-fuse-gmax-exploration-20261113.md)挑选“干净子集”，不混合分母或改写旧JSON/数值。三个配对不证明统计显著性、因果分解或数学上限；产品源码及生产配置未改。

外部根 `/data1/compactfs-real-gmax-formal-s76pga4t`；raw SHA `816de42a656267ef98ac04b7c305979ca39638adfb0dc78b67fc57dddf30c193`，summary SHA `93d006be8cc028bf763f18df1ea7c2429f33502111f6d41e3809d254c8f7fab4`。ELF、runtime绑定、计划及正常清理receipt完整SHA见JSON；执行授权不冒称独立审查。
