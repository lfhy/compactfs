# 属性编码移入队列的真实 Sync 筛选（2026-11-14）

候选未采用。真实100k Namespace 的八个场景中，总耗时与 API 阶段耗时均增加约10%–25%，八个耗时门全部失败；完整性、分配和最短计时窗口门通过。主线保留共同契约测试、基准与种子工具，UpdateAttributes 仍在准入前编码。未构建候选产品CLI、挂载或部署；整体XFS目标仍未达成。

完整源码、ELF、协议与历史失败、64行及32个配对场景见[JSON](metadata-attributes-queue-validation-20261114.json)，原件在 `/data1/cpfs-attr-defer2-khn9hv9y`。

## 候选与共同契约

隔离双方基于 `e1e2d4b`。候选只改 `attributes.go`、`store.go`：准入前保留完整校验，捕获独立Entry并清除Chunks/Xattrs，在可重试事务回调内编码并调用公共Put。所有引擎统一走此路径，没有Native类型分支。mutationMu、RAM发布时间、队列容量、WAL、取消/失败毒化和Sync边界保持；编码工作并未消失，捕获的Entry也增加了分配。

共同的 `attributes_deferred_test.go` 在bbolt/Pebble/native验证大manifest与64KiB xattr、调用方改输入/返回值、延迟与重试、截短后的独立metadata-only回调；非法完整输入在准入前拒绝且无发布。真实Native还覆盖已接受后取消继续提交、WAL失败与Barrier/Sync/Close毒化。基线与候选均通过，不把某种编码时机写成公共接口要求。Scope/unknown-Tx原有公共Put复制测试保留。

## 数据、计时与固定门槛

每个样本用真实100k文件Namespace，99999个空文件加一个仅元数据的一字节raw ref/xattr哨兵；没有backend数据或压缩负载。hot1024/wide100k、P1/P16，worker使用不重叠目标，每个目标0600/0644交替，所有调用实际改变mode，保留atime/mtime，ctime取实际时钟。

baseline测试ELF只制备一次各引擎关闭的模板：公共Save/Sync、native Compact、普通关闭、fresh全字段重开后记录manifest/producer SHA/volumeID。每次invocation以普通io.Copy到独占新文件，文件Sync并核对SHA；不用硬链接，不打开模板，不跨引擎复用。公共打开与完整100k预检预热后才计时；后续还核对模板不变、RAM及fresh重开全部字段。副本只对文件fsync，未对目录fsync，不声称副本可抗崩溃。

默认SyncInterval=50ms。worker全部ready后放行，从启动到全部join，再立即调用Sync，返回后才停止计时；没有验证空隙用于提前排空。API和终端Sync分列，计时后完整校验、普通Close及同volumeID fresh Open/校验/Close，共两代。`ns/op`是总墙钟/总操作数，P16也不是请求延迟分位数；终端Sync只执行一次，其ns/op是摊销值，不能称逐次chmod持久吞吐。

CPU0–7、GOMAXPROCS8、CGO=0、GOWORK=off、默认GC；没有额外forced GC、全局drop-cache或profile，Go testing本身会在fixture前做标准GC，CPU亲和不是预留。四对顺序B/C、C/B、C/B、B/C，8个fresh进程，每格固定400万次，64行、128次invocation（含每格N=1框架probe）、256000064次操作、256个普通engine代。种子4代及资格16次操作/32代另列。

Native P16 hot/wide的总耗时及API中位C/B均须≤0.95，其余六控制格≤1.03；所有逐对两指标≤1.10。每格C的B/op中位最多B+256、allocs/op最多B+2，预先允许有界Entry捕获而非RSS承诺。每个正式API窗≥1s。门槛均固定，失败不调参或替换样本；C四样本中位/B四样本中位不是配对比值的中位。

## 全部中位结果

| 引擎/目标/并发 | B 总 ns/op | C 总 ns/op | 总耗时增加 | API 增加 | B/op 增量 |
| --- | ---: | ---: | ---: | ---: | ---: |
| native-hot1024-P1 | 888.205 | 1068.330 | 20.280% | 20.293% | +176 |
| native-hot1024-P16 | 879.431 | 1043.155 | 18.617% | 18.617% | +171 |
| native-wide100k-P1 | 951.019 | 1101.797 | 15.854% | 15.851% | +176 |
| native-wide100k-P16 | 1033.716 | 1137.674 | 10.057% | 10.046% | +175 |
| bbolt-hot1024-P1 | 859.664 | 1077.703 | 25.363% | 25.365% | +176 |
| bbolt-hot1024-P16 | 841.030 | 1039.528 | 23.602% | 23.607% | +170.5 |
| bbolt-wide100k-P1 | 902.111 | 1102.418 | 22.204% | 22.212% | +177 |
| bbolt-wide100k-P16 | 1025.862 | 1241.957 | 21.065% | 21.078% | +180 |

八格耗时门均失败，逐对也各至少一项超过1.10。最坏是bbolt hot P1第四对API C/B=1.262708249；Native wide P16第二、三对虽低于1.10，仍完整保留。全部分配门通过，但B/op仍增加170.5–180、allocs/op全部+1；“在允许范围内”不等于分配优化。最短正式API窗为baseline bbolt hot P16第二对3.340715709s，所有窗口有效。

这轮只证明搬移编码没有提高本协议的吞吐。捕获变大与writer承担编码同时改变，未做CPU归因，不把回退唯一归咎于某一把锁、数据库或GC。whole-process rusage还包含复制、预检和重开，不能当API CPU。

## 历史尝试与最终资格

旧V1保留在 `/data1/cpfs-attr-defer-vkey5zi3`：QA十命令均0，但尾守卫因已退出测试留下两个已知普通文件失败，独立检查归属/锁/FD后清理，原exit1及completed=false不改。百万次协议完成六行baseline时多行不足原1s门，主动停止，未开始candidate fixed-N；6000006次含probe的旧前缀另存，不混入V2。V2的400万次和固定模板协议是在只观察baseline时长后修订，不能倒称V1预注册；原比例、分配及1s门保留，没有候选效应反馈。

V2原QA四次meta普通/race成功，全仓因既有compute取消测试失败，原exit1保留。独立test-only提交 `ed4c6c9` 修复测试假设：未读HTTP/1 body时，client cancel并不保证server立即观察取消。测试wrapper显式取消独立server context，先等queued handler退出、active仍阻挡，再取消active并核对ACK/资源/零发布/旧证拒绝；它不承诺网络断连传播时延。首个仅等待真实client传播的修复失败也保留；最终整包普通/race各34叶、目标各30轮/60叶通过。

冻结的两个物理工作树不改，只用固定codec测试overlay恢复全仓/vet；1567原输入严格包含在1595项扩展冻结内。继承四次meta各762PASS事件+1skip，恢复全仓2552PASS事件/29skip、vet、两测试ELF、baseline制种及B/C各8格1x资格全0。skip包含默认关闭的种子工具；PASS事件含父与子测试。模板producer SHA必须等于baseline ELF，全部regular文件绑定。独立ready复核211项通过后才开始正式样本。

正式8进程均0，完整64行/128invocation/256代通过。独立checker首次误把已清理fixture的历史path/SHA当作现存artifact而失败，尚未解析性能行；原脚本/失败结果不改，另存修正版只补历史清理schema。第二次从stdout/audit用精确有理数重算全部门槛，与原结果一致，没有重采；派生float展示比对使用1e−12容差，门阈无容差。此审阅者也编写资格复核/独立checker，独立的是重算，不是实验实现作者独立。

最终主树仅加入共同3个Go测试文件及文档；meta普通/race各762PASS事件+1skip，全仓2552PASS事件/29skip、vet全0。主树全部Go源码与实验baseline逐文件一致，只有另行提交的codec测试修复不同；meta运行时两文件确认仍为baseline。无产品CLI构建或新FUSE/XFS/xfstests结果。FUSE/Afero/blk仍复用原core/meta，无新option、CLI/TOML、默认值或确认边界。

QA、micro和最终主树测试的自有SID/PID清空，TMP移除、volumes空；模板作为关闭的证据保留。源码、ELF、模板、生产二进制/配置及 `/cpfs`、`/mnt/model` 原始挂载均通过守卫。没有部署或push。

## 单版本复现工具

在仓库根创建独占测试目录，显式制备种子后再运行基准。此例只复现一版，不替代本轮双版本固定顺序与原始证据；不要把种子准备或全量验证计入API吞吐。

```bash
bench_root=$(mktemp -d /data1/cpfs-attrs-repro-XXXXXXXX)
mkdir "$bench_root/templates" "$bench_root/volumes" "$bench_root/tmp"
CGO_ENABLED=0 GOWORK=off go test -c -o "$bench_root/meta.test" ./fs/meta
TMPDIR="$bench_root/tmp" COMPACTFS_ATTR_PREPARE_SEEDS=1 COMPACTFS_ATTR_SEED_TEMPLATE_ROOT="$bench_root/templates" "$bench_root/meta.test" -test.run='^TestAttributesQueuePrepareSeeds$' -test.count=1
TMPDIR="$bench_root/tmp" COMPACTFS_META_BENCH_ROOT="$bench_root/volumes" COMPACTFS_ATTR_SEED_TEMPLATE_ROOT="$bench_root/templates" GOMAXPROCS=8 taskset -c 0-7 "$bench_root/meta.test" -test.run='^$' -test.bench='^BenchmarkAttributesQueueSync$' -test.benchmem -test.benchtime=4000000x -test.count=1
```
