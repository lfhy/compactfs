# Go 1.26 collector/runtime 编译配置对照（2026-11-13）

同一份干净 `b7a631d3327121acc07fccf5e88298ceeb64e98d` 源码对照默认 Green Tea 与
`GOEXPERIMENT=nogreenteagc`，完成12个真实 native FUSE 样本、360万次单次删除。
吞吐配对中位 P1 +3.21%、P16 +1.68%，但未通过预定逐轮门槛，停止此轴，
产品源码、构建默认和部署均未改变。完整逐行值及外部原始记录 SHA 见
[JSON](metadata-collector-runtime-diagnostic-20261113.json)。

## 固定输入与确认边界

本机 pve30，Xeon Gold 6336Y、AlmaLinux 10.2、Linux 6.12.0-211.73.1.el10_2.x86_64，
`/data1` 为 `/dev/nvme3n1` 上的 XFS。daemon/helper 固定 CPU0–7、GOMAXPROCS8；
CPU affinity 不表示独占 CPU。raw/4MiB、本地 worker、读写 worker 各4、读缓存32MiB、
write queue32，backend sync、本地独占元数据缓存1小时、default_permissions/noatime、
默认 PLUS、cached/write-through；无 writeback/history/staging/备份。

每个样本独立新卷：10万空文件稳定基集，30万新空文件完整预检并同步后，每个名字
只调用一次 unlink。API 时钟仅含原 helper 的 worker 放行到 join；普通修改仍在原生
队列接收后发布 RAM，不逐文件 fsync。API 后真实目录 fsync 排空并同步元数据，
核对完整基集与名字消失，普通卸载并等待进程0退出；再用同一配置的新进程重开，
不 reseed，重复完整校验后普通关闭。

两产品 ELF 均由本机 go1.26.0、`CGO_ENABLED=0 GOWORK=off go build -trimpath` 构建。
唯一编译参数差异为 `GOEXPERIMENT=nogreenteagc`；GOAMD64 默认v1，
GOGC/GOMEMLIMIT/GODEBUG/GOFLAGS 等原值均未设置。所有准备、同步、修改与校验使用
同一原 helper `8f2394d9…`（默认 GC），仅 helper 设置 `GODEBUG=asyncpreemptoff=1`。
没有关闭 GC、手动修改 GOGC/GOMEMLIMIT、增加 profile 或搜索调度参数。

Go 1.26 的 [官方说明](https://go.dev/doc/go1.26#new-garbage-collector)将该开关列为
临时退出机制。它同时改变标记路径、span 布局/对象容量、工作队列和 worker 调度，
本轮只支持整套 collector/runtime 编译配置的比较。没有精确 API GC/分配采集，
不能据此把差异归因于某个 mark 函数、缓存局部性，或认定 GC 不是瓶颈。

## 预定规则与全部结果

P1 顺序 AB/BA/AB，P16 BA/AB/BA，A为默认、B为nogreen，每轮每条件均使用新卷。
预先要求至少一个并发度的三对吞吐收益全部≥5%，另一并发度每对回退≤3%；
每并发度三对 mixed CPU/op 比率中位增幅≤10%，并且所有正确性/资源守卫通过。
失败后不追加样本、参数或 profile。三对不是统计显著性证明。

| 并发 | 轮 | 默认 API 秒 | nogreen API 秒 | 吞吐配对变化 |
| --- | --- | ---: | ---: | ---: |
| P1 | 1 | 8.745115936 | 8.739941045 | +0.0592% |
| P1 | 2 | 9.136809315 | 8.712055102 | +4.8755% |
| P1 | 3 | 9.012937769 | 8.732723279 | +3.2088% |
| P16 | 1 | 10.282667612 | 10.867110607 | -5.3781% |
| P16 | 2 | 10.906329867 | 10.726443370 | +1.6770% |
| P16 | 3 | 10.767952960 | 10.397788062 | +3.5600% |

两并发度均没有三轮全部达到5%；P16首对−5.3781%还越过了−3%的回退门槛。
mixed CPU/op配对中位为P1−2.4615%、P16−2.0068%，CPU门槛通过；
它不能替代失败的吞吐门槛。采集完成和性能采用分开判定。

| 并发/配置 | 组吞吐中位，次/s | 组 mixed CPU/op 中位，µs | 主代 VmHWM 范围，MiB |
| --- | ---: | ---: | ---: |
| P1/default | 33285.48 | 39.0110 | 1357.29–1403.36 |
| P1/nogreen | 34353.54 | 37.9122 | 1339.33–1386.16 |
| P16/default | 27860.45 | 59.0896 | 1358.57–1400.57 |
| P16/nogreen | 27968.26 | 58.4401 | 1345.19–1402.35 |

组中位数之比与逐轮配对比率的中位数不同，门槛使用后者及逐对未舍入值。
mixed CPU/op = `(daemon进程Δuser/system ticks / CLK_TCK + helperΔuser/system秒) / succeeded`。
helper rusage紧邻API，daemon observer略宽，含异步worker/GC及少量汇总；
该量不含后续终端同步/排空，不是完整持久化成本。VmHWM取普通卸载前，
覆盖启动、准备、API、同步与校验；不是API heap/峰值或直到退出的完整高水位。

P1六行GETATTR均299999，P16为599589–599762，LOOKUP均0；这些是聚合请求数，
没有本轮逐次NodeID归因。计时最短8.712055102秒，四个短资格样本不混入分母。

## 回归、原始记录与后续

候选完整 `go test -count=1 ./...`、`go vet ./...` 和纯Go构建通过；
全仓有2374个测试PASS事件、27个skip，事件数含父组。默认相关四包及候选race四包
各1209个PASS事件、25个skip。随后默认普通、候选普通、候选race各运行同一9项
真实FUSE集合，每组102个实际叶、0skip/0fail、进程退出0，总306叶。
覆盖epoch/prefence/parent晚wire、core属性flush成功/失败、打开后unlink、mmap、
真实取消和write-through失败；parent负控INCONCLUSIVE均0。取消用例会有意强制
卸载自己的测试挂载；不能把此集合说成全部普通卸载或完整xfstests。

正式前四卷资格各32768次删除，总131072次成功；8代普通关闭、4次无reseed重开、
36对utility日志均通过。正式12卷全部300000次成功、0错误、完整校验及同步通过，
24代普通umount/stockWait/进程wait0、12次无reseed重开、108对utility日志均核对。
这些CLI关闭没有显式ServeDone探针。784个绑定文件、生产二进制/配置与`/cpfs`挂载
保持一致，自有helper session、进程、socket和挂载全部清空，无异常清理。

外部归属目录为 `/data1/cpfs-collector-axis-tyncawra`。正式原始结果为
`formal-run/results.json`，SHA
`541f7d751f5254f09f8c0602f3ea27b534a404e7fa8b8a0072f615455adb385b`；
计划、runner、ELF/源码清单、单元/race/内核日志、资格和两份独立核算的路径与SHA
均在配对JSON中保留。未安装二进制或修改生产卷、配置、内核、sysctl或设备。

本轮没有同轮XFS对照，也没有把热点stat、宽集stat、目录、create/rename/chmod
全矩阵重测，整体目标仍未完成。当前不同版本的XFS差距见
[缓存实测](metadata-kernel-cache-validation-20261113.md)、
[native所有权实测](metadata-native-ownership-validation-20261113.md)和
[真实卷GMAX对照](metadata-fuse-gmax-real-validation-20261113.md)。
下一步候选是空数据/空扩展属性末链接删除的预编码，先测Namespace准备分配与真实
边界，再做挂载对照；本报告不将尚未通过验证的草稿写成已实现收益。
