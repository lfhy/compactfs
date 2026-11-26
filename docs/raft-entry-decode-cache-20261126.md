# Weighted Raft 逐字节复核的解码缓存

本步只减少已验证 WAL 条目的重复 JSON/base64 解码与 checksum marshal，不减少
WAL读取、持久事务、quorum、Sync、RF3回执或native Apply。相对5d3c3b1，两组真实
进程诊断的吞吐中位数观察从70.830→81.141 ops/s（c1，+14.56%）、
86.826→102.179 ops/s（c8，+17.68%）。这是同宿主小矩阵观察，正式旧/新资格仍未闭合。

## 数据与资源所有权

[entryOptionalLocked](../utils/raft/types.go) 每次仍执行bbolt View/Get读取当前key。
只有index相同且**整份当前raw bytes**与先前完整验证的owned快照逐字节相等，
才复用解码结果。不能只比较checksum、长度、index或内存时间戳。
未命中按原顺序Unmarshal→Index校验→validateEntry，错误不被缓存；当前缺失、
DB错误、覆盖、损坏或关闭不会由旧缓存补成成功。index0和snapshot base term的
既有路径保持不变，persist/Append/commit/ACK/Apply顺序完全未改。

[entryDecodeCache](../utils/raft/entry_cache.go) 是每Node私有的8项FIFO，raw加decoded
Data合计最多1MiB，另有固定8项结构和有界kind/checksum字符串开销；过大合法entry
保持普通完整校验读取，不先分配缓存副本。不增加CLI/TOML参数或卷/WAL/快照格式。
它由原Node.mu保护，Open发布前仍为单线程；该进程内锁只管理缓存，并非一致性证明。

只有完整验证成功后read-through写缓存，raw须从bbolt mmap复制，Data也独立复制。
首次miss返回的Data及每次hit返回的Data均与缓存分开拥有；外部Call可以在Node.mu外
使用或修改返回Data，不能污染后续复制/Apply。移除项清空引用，缓存随Node生命期
释放；不持有事务、FD、goroutine或任何新取消所有权。overwrite/truncate/compact
后仍实际Get并比较，旧缓存不能复活已删除条目，重开仍执行原全WAL校验。

此路径只影响weighted engine，HashiCorp engine没有该cache改动。生产默认仍weighted，
显式HashiCorp接线与迁移保持原边界；三种导出继续复用既有Meta/Authority服务。

## 相同写入矩阵的真实A/B

证据根：`/srv/compactfs-xfs/disk4/cpfs-raft-decode-ab-20261126.x_x6x51i/`。
base从git archive 5d3c3b1独立纯Go trimpath构建；candidate为该父提交加完整生产补丁。
实际入口run.py导入现有benchmark runner，明确声明且实跑每轮400文件×c1/c8、256B
raw、新数据，每操作CreateData+WriteAt+Sync(true)+Close；writeback/read cache/
read ahead均关闭。每轮独立3 weighted Meta、3 RF3 Local Data、1外部Auth（仅一个
voter）和1 Gateway，同宿主loopback，不推导3节点Auth或跨物理机资格。

| 运行 | c1 wall s | c1 ops/s | c1 P50/P95/P99 us | c8 wall s | c8 ops/s | c8 P50/P95/P99 us |
| --- | ---: | ---: | --- | ---: | ---: | --- |
| base1 | 5.620938 | 71.608 | 13699/15428/16372 | 4.635617 | 86.466 | 83043/105318/113999 |
| candidate1 | 4.970012 | 81.152 | 12165/13699/14538 | 3.934734 | 101.971 | 70876/93519/103253 |
| base2 | 5.721425 | 70.052 | 13973/16372/18437 | 4.601609 | 87.186 | 81414/103253/113999 |
| candidate2 | 4.969946 | 81.130 | 12165/13699/14253 | 3.932588 | 102.386 | 69486/89888/101228 |

顺序base1→candidate1→base2→candidate2，leader依次2/2/1/1；其他宿主负载保留，
本轮四次诊断不与新增测试、microbench或CPU capture重叠。每轮800成功、0失败，
两个stage各自三个Data新增对象path-set/SHA-256相关性及客户端抽样完整读回通过，
owned cleanup全部为空。内容相关性不等于逐成功API receipt transcript。
c1/c8 wall中位数观察缩短12.36%/14.83%，P50中位数缩短12.08%/14.65%；两个样本
没有统计区间，不能外推正式扩展性。5个application command及全部持久屏障仍保留。

`diagnostic-manifest.json` SHA-256为
`895ae2c2b39c3fac84446c6b4903c682aff34f3879aa4306810b0f6b6399cb8b`，
绑定base commit、双binary、实际wrapper、四轮report/summary/exit、冻结源码SHA和
含新增entry_cache.go的完整生产补丁。report内runner argv来自被导入runner；实际
入口为已绑定run.py。主checkout允许本步dirty，只据补丁和binary SHA绑定候选。

## 恢复、微基准与CPU诊断

新增回归先warm再覆盖同index、bitrot/坏checksum/错误index/非法kind/JSON、删除、
关闭与重开损坏WAL，并验证首次/重复读取的Data无别名、owned raw和双容量边界。
真实Node.Handle Append冲突/坏批拒绝、InstallSnapshot尾部替换删除、CreateSnapshot后
重开验证与CompactWAL事务回滚/删除都不能被缓存掩盖。这些是本地WAL/状态机API测试，
包含禁用或假transport，不能称为三进程网络或掉电测试。

全部最终命令exit0，Go1.26.0 linux/amd64（go.mod最低1.25.0）：

| 检查 | 结果 |
| --- | --- |
| EntryCache focused | 0.220s |
| raft / Authority 整包 count=1 | 12.830s / 30.630s |
| raft / Authority race count=1 | 15.745s / 41.548s |
| go test ./... / go vet ./... | 通过 |
| go build -trimpath -o bin/compactfs . | 通过 |

常规CGO_ENABLED=0，race CGO_ENABLED=1，均GOWORK=off，使用短
TMPDIR=/srv/compactfs-xfs/disk4/t.PwcyZy。构建bin与A/B candidate SHA相同。

### 固定次数本地微基准

BenchmarkWeightedRaftEntryRead在同一真实bbolt DB分别测旧完整读取、当前缓存读取，
另保留不含DB的checked-decode基线；不能把纯decoder与DB耗时直接相减解释收益。
Intel Xeon Gold6336Y、默认GOMAXPROCS96；其他既有宿主负载保留，本次微基准在
A/B、profiling、full/race门禁结束后运行。256B/4096B为10000x×5，64KiB为1000x×3，
每payload五case，总515000次measured operations，低于100万上限；并非515000文件。

| payload | DB完整热读 median ns | DB缓存热读 median ns [range] | B/op完整→缓存 | alloc/op完整→缓存 |
| --- | ---: | --- | --- | --- |
| 256B | 5934 | 994.7 [951.4,1025] | 1643→816 | 19→10 |
| 4096B | 45906 | 2535 [2464,2708] | 12073→4656 | 19→10 |
| 65536B | 664745 | 21191 [18950,21297] | 178044→66096 | 19→10 |

自然轮读9个条目使8项cache持续miss，loop不手动清cache；64KiB受byte界约容6项，
仍自然全miss。冷读因复制owned raw/Data付出实际代价，不能隐去：

| payload | DB完整cycle9 median ns | DB缓存cold-cycle9 median ns | 耗时增加 | B/op完整→cold |
| --- | ---: | ---: | ---: | --- |
| 256B | 5907 | 6358 | 7.64% | 1643→2351 |
| 4096B | 46125 | 49771 | 7.90% | 12078→22442 |
| 65536B | 665329 | 691524 | 3.94% | 177142→333869 |

cold分配均19→21；顺序重放/低复用读取可能承担该成本，不能把热读倍数当整体吞吐。
bench-small.log、bench-large.log和bench-summary.json保留所有样本、range及515000计数。

### 独立4000×c8 CPU capture

run-profile.py另起base/candidate集群，各4000次256B同写路径、0失败、RF3内容相关性/
抽样读回通过，owned清零；profile manifest均complete，12/12 capture完成。
CPU从first-write-stage开始采20s（基线整个stage43.682s、候选38.547s），leader分别1/3。
该探针扰动负载，其吞吐不与普通A/B表混算。其他heap/allocs/mutex等在readiness采集，
不能充当热写阶段的分配/锁争用证据。

| 累计CPU样本 | base s | candidate s |
| --- | ---: | ---: |
| 总CPU样本 | 23.60 | 24.73 |
| entryOptionalLocked | 2.54 | 0.67 |
| encoding/json.Unmarshal | 3.50 | 2.17 |
| gcBgMarkWorker | 4.86 | 5.72 |

累计栈相互重叠，20s窗口内完成操作数没有逐项绑定，不能按op归一化或相加；
只支持重复解码热点下降，**不支持整体GC下降**。GC与其余RPC/持久事务仍需继续处理。
原始pprof、cumulative文本、完整stage报告和profile manifest均保留。

verification-manifest.json SHA-256为
`b7e4dbdfe7b5363da2ae553e9c5ddb853f600093c7cbf4cf48a85a3b4f1a2d29`，
绑定最终测试补丁、日志/退出码、固定次数微基准及两次CPU原始证据，且链接普通A/B
manifest。全部运行数据位于disk4隔离目录，未写/data1或停止其他工作负载。

## 未闭合

direct.begin/publish/renew/commit与Authority门禁仍有串行等待，五个持久命令和多次
独立事务尚未合并。正式绑定当前HEAD的旧/新矩阵、跨物理机、物理掉电、RAID/EC
在线故障写入与完整生产rollout仍待完成；本步不宣称Multi-Writer总体研发验收结束。
