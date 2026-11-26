# Namespace native 单 Authority 事务候选未采纳（2026-11-27）

结论 **NOT_ADOPTED**：预声明性能 screen 为 **NOT_MET**。三对 c1/c8 中位观察为 +0.1300378% / −0.0433595%，
c8 仅 1/3 配对正向，未达原 c8≥5%、至少2/3对正向门槛；c1回退≤3%一项满足。不改门槛、不重跑凑 PASS。
配套[机器摘要](namespace-native-atomic-screen-20261127.json)；以下 PASS 均限当时实际门禁范围，不等于采纳或稳定提速。

## 候选与当前主树

私有根 `U=/srv/compactfs-xfs/disk4/cpfs-namespace-native-atomic-20261127.j3qv8fbt`；候选源码为 `U/source-v2`。
五份生产 Go、六份新测试、三份叶指南从未合入 main；筛选期间 main 基线保持 clean `e4bfb8b3c600cd6b2a26cdb7145c7706dfb871f4`，无需撤回生产。
`RegisterDurableNative` / `NewDurableNativeEngine` 仅为私有候选的本地显式接口，当前 main 无此新增接口或持久化保证。
五份生产为 `fs/cluster/authority/{authority.go,weighted_authority.go,durable_native.go}`、`fs/replica/engine.go`、`cmd/server/meta_raft.go`。
production patch SHA `6e6a5e3702384322d4e8b41f5b6fd29d6ae2ec52d6f2d9b5e359b9ea594a66e7`；source-v2 的658份基线测试逐字不改。
完整候选1385 Go/module（1381 Go+4 module），map `e128bf5aac2129233f46ac775d8abb1802b8417cc3d1cbae105f1b0c3bdf92ad`。
A/B仅移入五份生产，base/candidate1378/1379输入，六份新增测试不参与构建；生产字节与完整测试候选相同。

候选仅选择 weighted Meta 的已知 raw bbolt/Pebble/native `meta.Open`；默认 SyncInterval 不改，原 ApplyReplication 显式 Sync 保留。
fresh stable 命令在原生 edits+marker 原子提交和真实 Sync 成功后写一笔默认同步 Authority Tx，再发布 RAM；不是跨数据库原子事务。
原 NewEngine/未知wrapper/HashiCorp/paired、旧pending/duplicate/abort及placement原路，S prepare前cut/Activation guard不变。
原quorum/term proof/native Sync/RF3/Lease/Fencing/独立第三Sync与成功ACK边界保持；wire/卷/journal/batch格式不变。
native-ahead只能依靠真实committed Raft tail幂等Apply+Sync恢复；snapshot仍先exact-cut安装后tail，不准marker-only ahead旁路。

## 实际门禁与历史失败

v1基于22bcc95的首次full在既有eventual副本重开处真实EADDRINUSE，原FAIL/INCOMPLETE与当时产品结果完整保留。
V已独立提交上述e4bfb8b端口所有权修复；source-v2在新基线重新定向、完整QA和实际产品资格，未覆盖或改写旧轮。
定向普通/race均exit0、输入不变，wrapper8.487743/17.147345s；三后端×默认/Always/Never真实Sync及幂等重放、
实际core第三Sync错误、新native-first取消/同term重激活拒绝旧cut、旧Register四边界SIGKILL重开、exact snapshot→tail均覆盖。
旧base22bcc95两精确负控仍为历史观测：只撤fast分派得两Tx而非一Tx；只撤Sguard触发重复seq1/histories-diverged；未重跑改称v2证据。

source-v2完整QA均exit0：affected48.557635s、full23.957267s（54ok/3cached）、race9包63.575345s、vet1.544219s、build1.995817s。
旧artifact名称`race8`仅兼容schema，实际argv有9包。上述时长为wrapper，非Go包时长。
真实产品weighted普通/实际race13.513313/39.254781s、Hashi netns普通/实际race15.746323/25.960200s，均exit0、源不变且自有资源清理通过。
产品manifest409引用，SHA `11081106fe2ced0f874cdc0127ea4441e1e3fd6e5d8120273141edcf059981e7`；明确匹配私有候选、不匹配main。
根QA manifest SHA `d038d06ba5f158c568007a4c32a0d8890631dfe8217add1e072b9e0377279b35`，QA/产品严格串行。
拒绝记录 main 的1378 Go/module仍不变；docs阶段full/vet/build为2.174249/0.503886/1.322696s且均exit0，不是候选的新一轮资格。

## 三对固定筛选

同宿主loopback，3Meta等权priority100/80/60+1Auth+3RF3 Data+1Gateway；每侧先c1后c8，各400次256B raw，1MiB最大chunk，backend逐Sync(true)。
Gateway proxy原CreateData→WriteAt→Sync(true)→Close；GOMAXPROCS2/GOGC200、CGO0/GOWORKoff，缓存未清、用户活负载保留，未用FPGA。
Linux/amd64、Go1.26.0、Xeon Gold6336Y 2.40GHz（2socket/96logical）；数据仅disk4隔离目录，不写/data1、不停服务。

| 对次 | base c1 | candidate c1 | base c8 | candidate c8 | c8配对变化 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 111.749 | 109.953 | 138.378 | 137.944 | −0.313634% |
| 2 | 110.354 | 112.108 | 136.101 | 139.015 | +2.141057% |
| 3 | 111.506 | 111.651 | 140.090 | 138.318 | −1.264901% |
| 中位 | 111.506 | 111.651 | 138.378 | 138.318 | −0.0433595% |

单位ops/s；rate为成功数除实际worker最早start至最晚finish的union区间，非whole-case wall或相加worker rate。三样本无CI，不称稳定收益/回退。
六case均exit0，12guards及before/after源码/ELF绑定不变。独立首审PASS：1560checks、940refs、0issues；4800measured+5184setup_only，0失败。
156完整读回为原helper计数；最终RF3实体28800文件核path-set/bytes，不是逐ACK receipt或完整历史stage路径证明。
首审SHA `5ce7a90aef40d1d0d7be521d7974d9ba8d21c8a1d9c6d2a8d9fd1363a653238f`；不重跑审计、不提升原false覆盖/receipt标志。
原审计limitations有复用R的placement静态措辞，原件保留；本U实际namespace范围以五生产patch/plan/source为准，不称placement新接线。

## 整case核账与未闭合项

独立只读核账PASS（仅整case fixed-formula）：18DB的36个bbolt meta页FNV有效，每case三副本current journal相同；每副本选定TxID由8399降为5866。
每case的4999命令为namespace2533/placement865/lease1601；三对差2533全来自namespace，placement/lease/bootstrap差均0。
这包含setup/异步lease释放/volume分配/后测delete，不是timed-op事务数、fsync syscall观测或吞吐因果归因；原结果和只读stat保留。
Tx首执0重跑/0Go/0负载，manifest SHA `4c933a35aeeaa45edfb2ca4e5e379ea72a07fa4f81d65ba0a00ceb59322b18af`（12refs）。
候选正确性/真实产品通过不转为main接口、持久化或吞吐资格；当前性能差距、长锁/convoy仍OPEN。
Bootstrap任意并发、已分歧committed WAL修复、当前HEAD百万/正式旧新、在线RAID、跨物理机与掉电仍OPEN。
旧草稿、v1/v2源码、FAIL/负控、产品、A/B、审计及所有身份凭据原件留在隔离目录，不覆盖历史证据。
