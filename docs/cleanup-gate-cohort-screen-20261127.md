# Cleanup gate cohort：未达到提速采纳门槛

本候选 **NOT_ADOPTED**，从未合入主树。基线 `668aad2`，三对同宿主真实集群 A/B 的8并发中位仅观察到 +1.944%，低于构建、运行前声明的5%门槛。全部候选源码、新旧测试、负控失败和实跑数据保留在disk4私有目录；不改阈值、不重跑样本。[机器记录](cleanup-gate-cohort-screen-20261127.json)绑定原始SHA。

| 集群写并发 | 基线中位 ops/s | 候选中位 ops/s | 各侧中位变化 | 正向配对 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 110.764 | 108.964 | −1.625% | 2/3 |
| 8 | 135.199 | 137.827 | +1.944% | 2/3 |

并发1仍为分布式集群，不是历史旧单Writer。预声明要求c8各侧中位提升≥5%且至少两对正向、c1退化≤3%，同时全部正确性/产品/首审通过；本次提升项未满足。三对短测也不证明稳定生产收益或单一因果。

## 实现与真实结果

当前 [worker](../fs/cluster/files/lease_cleanup.go)在进入Authority gate前收集cleanup。候选新增仅在隔离源码中的 `writerlease.Manager.ReleaseBatchFunc` 与files私有可选接口，把同步收集移入真实Transact prepare。最多扫描64项、不加linger；首项原deadline不延长，较早deadline的未选任务保留在最多63项carry首次另试。选中任务遇成功/取消/未知结果均不自动重放，permit/WG恰好归还，Close仍join生产者→seal→等待worker；不支持该能力的embedder保持原路径。

原owner/id/epoch/fence/Expires精确匹配、v1 release/既有v2 revoke、quorum、Sync及RF3保持。无新wire/WAL/snapshot/卷格式，无CLI/TOML/option变化，三种export仍共用原core/files链。**主树没有新增这个API**。

真实单voter Authority gate回归中三个任务提交一笔命令；精确负控只关闭新worker分支，原路径产生 `[1,2]` 两批、`Authority.Last 11→13`，实际退出1。恢复后四个新files测试通过；另四个writerlease测试覆盖门禁后收集、重开重放、renew/旧token、错误/取消与同步slice所有权。全部661份既有测试原字节保持。这是局部功能证据，不外推跨机/掉电。

**实际A/B没有发生多token合批。** 停服后只读核查18个DB，每个journal完整连续 `1..4999`、无裁剪/缺口，每case三副本一致；各副本均800条单token v1 release、800个完整token、v2 revoke=0、bbolt Tx.ID=8399。整轮包含setup/cleanup，不能当timed fsync采样或收益归因。冻结ELF与实际Manager组装证明候选路由，既有事件本身不能唯一识别函数调用。单元测试可构造的聚合机会未在本矩阵实跑中出现。

首次只读核账工具把producer的 `cleanup_errors:null`误要求为 `[]`，解析DB前FAIL；原件保留。v2只修该谓词为原auditor同样的空值判断，原parser字节保持，随后18DB核账PASS。没有重跑A/B、SDK或首审。

## 验证与环境

候选根1383份Go/module、720 production、663 tests，map `dba46eae…4863a`；baseline/AB归档各1381份，仅3份production差异，AB保留661份旧tests，两个新测试文件在根候选门禁执行。普通两包20.184s、实际race两包46.786s、全量48.033s、vet1.566s、纯Go构建2.763s均exit0。继承schema的 `race8`只是artifact名，实际仅files/writerlease两包；历史 `main`字段本轮指私有C/source。

真实weighted普通/race产品9.297/34.302s、HashiCorp普通/race20.348/26.651s均PASS、非SKIP，owned进程/端口/mount/network清理通过；候选A/B与产品ELF同为 `bc3ec0a3…a72c`。这些PASS仍不能替代性能条件。

矩阵为每对每侧400次并发1和400次并发8，256B CPU raw、最大1MiB固定chunk，backend逐次CreateData+WriteAt+Sync(true)+Close，GOMAXPROCS2/GOGC200。三Meta等权1/1/1、priority100/80/60，1Auth、3RF3Data和Gateway，同宿主loopback；Go1.26.0、module最低1.25.0，CGO0/GOWORKoff，raceCGO1。原SDK与producer字节保持，仓库脚本默认值未改；本次screen矩阵已单独预声明，数据/cache/TMP仅disk4；不写/data1、不drop cache、不停止用户负载。

6case与12次前后绑定检查成功：4800测量写零失败、5184 setup、总9984 stage记录，156次抽样完整读回；独立首审1561 checks/941 refs/0 issues，只执行一次。28800个RF3物理文件为整轮关联核账，不代表每个ACK/mapping逐项覆盖；没有完整读回全部4800项。

主树Go/module仍1381份map `c14d7e21…c7723`，原源码/测试保持。下一步实现weighted多命令durable batch原语，再处理Authority虚拟prepare/StageBatch与跨域Fence→mapping顺序；现有Entries数组和存储批事务不等于已接线的安全组提交。不能提前发布RAM、省Sync或自动重放未知结果。

整体性能差距、当前HEAD正式旧新/百万资格、通用组提交、完整rollout、全局代际退役、在线RAID重建、跨物理机与掉电验收继续OPEN。见[验收](multiwriter-acceptance-matrix.md)与[环境](multiwriter-environment.md)。
