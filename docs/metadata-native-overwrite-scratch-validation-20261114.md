# Native 覆盖发布 scratch 筛选（2026-11-14）

候选拒绝。四个无显式长期 View 的 native 属性更新格，API 与含终端 Sync 的总耗时均未达到至少5%的改善门槛；hot P16 还未过分配门。其余三个 primary 分配门、十个控制格、全部逐对上限、窗口、正确性与正式结束时资源守卫通过。未构建候选产品 CLI，未运行候选 FUSE/XFS 或部署，整体 XFS 目标仍未达。主线仅新增本报告与索引；后验 CPU 诊断及其资源复核已经完成，不改变原性能门槛和拒绝决定。

[配对 JSON](metadata-native-overwrite-scratch-validation-20261114.json)保留14格完整中位数、全部56个配对及运行时 patch 内容，112行原始 stdout 和224条 audit 经原始结果/唯一 checker 的路径与 SHA 追溯，无需把大原件复制进仓库。前一步[有界覆盖发布负结果](metadata-native-overwrite-validation-20261114.md)保持原样，旧样本不并入本轮。

双方基于 `92a59dcfea2b`。C 是完整 R13 有界现有键覆盖发布方案，加一个由 `e.writer` 独占的 lazy scratch：首个已存在键命中后才分配 capacity256，后续 attempt 重用，按原 used 长度清空 node/value 引用、丢弃 latest map，再完成或重试；panic unwind 的 defer 在 writer unlock 前兜底。每项在 amd64 为32B，已命中的 engine 最多长期保留8192逻辑字节的空 backing，另有 engine 状态；这是布局成本，不是 RSS。新键、Delete、迭代或第257个 Put 仍物化原 COW；物化保留 used 长度至 cleanup，失败余组永久 COW 重做。

公共 Put 仍复制输入，原全部 WAL 操作、CRC/序号/预算、512队列、100µs/256 collector、取消/poison、Sync/Close 边界不变。View 与 root 捕获同锁 pin；全部 WAL 和必要 SyncAlways 成功后，发布再次确认没有旧 View 才改已定位节点的 value，有读者则 COW，不等待读者。primary 的属性回调仅1Put且无 Get；不能把未测的 latest-map 命中、批大小分布或假定 AVL 减少量作为本轮失败因果。主线不采用四份 runtime 或候选私有资源测试。

完整100k Namespace：99999空文件加一条一字节 raw-ref/xattr 元数据哨兵，无数据/codec/backend 吞吐。hot1024/wide100k 采用互不重叠的 worker 目标并交替 Mode，保留 atime/mtime；ctime 使用公共返回与 API UTC 范围，非独立最后写入时间 oracle。baseline 本轮制备、Compact、普通关闭和 fresh 全验后生成同引擎只读模板；每 invocation 纯复制到独占新卷，核对 SHA/卷ID，不硬链接、不在模板打开引擎。

默认 SyncInterval50ms。worker parked 后放行开始计时，全部 join 后立即 Sync，中间无验证间隙；总 ns/op 含 API 与终端 Sync，完整 RAM 字段核对、普通关闭和 fresh 重开在计时外，每 invocation 两代。held 四格以同一公共 View 跨 API+Sync，计时外全验完整旧 seed；cycle 两格每单位为一次 Create→Unlink，即两次 API，allocator/完整名字及 orphan 另验，root时间只有 API 范围与 RAM/fresh 一致的弱 oracle。一次末尾 Sync 不等于每次 fsync；P16墙钟摊销不等于请求延迟。复制文件同步但目的目录未 fsync，不声称副本抗崩溃。

主机记录为 Linux `6.12.0-211.73.1.el10_2.x86_64` / Xeon Gold6336Y，owned 文件在 `/data1`；CGO0、GOWORKoff、CPU0–7/GOMAXPROCS8、默认 GC，未新增 forced GC、drop-cache、profile 或并发压测到原门槛样本。Go testing 本身仍会在 fixture 前 GC；亲和范围不是CPU预留。构建工具路径为 `/usr/local/go/bin/go`，本稿只读 installed VERSION 为go1.26.0，非另立的采前工具链快照。此轮没有同轮 XFS 对照。

四对顺序 B/C、C/B、C/B、B/C，每个 side-position 先 attributes 后 cycles，共16个 fresh进程。属性12格各400万更新，cycle2格各50万 cycle；112行正式样本、224次含N=1框架probe的调用、448普通代。属性384000096次 API，8000016 cycles 对应16000032次 API，总400000128次 API；单位分别保留，不算混合吞吐。种子4代、1x资格28格/32次API/56代另列，不加入正式分母。

采前门槛：四 primary 的 C四样本中位/B四样本中位，双时间≤0.95、B/op≤B−64、integer allocs/op≤B−1；bbolt4和held4双时间≤1.03、B≤B+8、alloc不增；cycle2双时间≤1.03、B/cycle≤B+256、alloc/cycle≤B+2。全部56配对双时间≤1.10、正式API窗≥1s，并须通过正确性/资源守卫；原阈值及N未变，无替换或补采。

表中变化为各侧四样本中位比值，**不是逐对变化的中位**；JSON保留全部逐对正负值。B/op小数来自四样本中位。

| 场景 | 总耗时 / API耗时变化 | B/op B→C | allocs/op B→C | 联合门 |
| --- | ---: | ---: | ---: | --- |
| native-hot1024-P1 | -0.384% / -0.378% | 684→602 | 9→8 | 失败 |
| native-hot1024-P16 | +3.714% / +3.723% | 656→601.5 | 8→8 | 失败 |
| native-wide100k-P1 | +4.453% / +4.461% | 686→607 | 9→8 | 失败 |
| native-wide100k-P16 | +2.201% / +2.202% | 696→607 | 9→8 | 失败 |
| bbolt-hot1024-P1 | +0.158% / +0.158% | 616→616 | 10→10 | 通过 |
| bbolt-hot1024-P16 | +0.305% / +0.305% | 591→591.5 | 10→10 | 通过 |
| bbolt-wide100k-P1 | +0.316% / +0.326% | 620→620 | 10→10 | 通过 |
| bbolt-wide100k-P16 | +0.374% / +0.391% | 737.5→737.5 | 10→10 | 通过 |
| native-held-hot1024-P1 | -0.637% / -0.624% | 684→684 | 9→9 | 通过 |
| native-held-hot1024-P16 | -1.088% / -1.080% | 656→655 | 8→8 | 通过 |
| native-held-wide100k-P1 | +0.537% / +0.541% | 686→686 | 9→9 | 通过 |
| native-held-wide100k-P16 | -1.476% / -1.482% | 696→696 | 9→9 | 通过 |
| native-create-unlink-P1 | +1.038% / +1.023% | 3861.5→3874.5 | 48→48 | 通过 |
| native-create-unlink-P16 | +0.842% / +0.821% | 3863.5→3856.5 | 48→48 | 通过 |

四 primary B/op 分别−82、−54.5、−79、−89；hot P16 的 alloc8→8，同时未达到−64B和−1alloc，另外三格虽省1alloc也不能覆盖时间门失败。最坏逐对为 wide P16 第3对总耗时 C/B=1.0560069328543522；最短正式API窗为 cycle P1 第2对 baseline2.222338745s。十控制通过也不等于零成本，完整原始数值保留。

QA 实际17命令全0：B meta普通/race各684叶/1skip（777 PASS事件），C各691叶/1skip（786事件）；C目标普通/race各30轮570叶（690事件），C全仓2265叶/29skip（2576事件，50包PASS），vet、两testELF、两escape、两侧held-commit各12格1x、baseline seed及两侧14格1x均通过。C-only资源测试4tops/7叶实际通过并计入重叠资格，不能把多轮叶数相加称独立测试总数。它通过真实queue/WAL gate证明缓存曾有 node/value/map，公共完成后持writer检查整个capacity无引用；**单靠取锁不能动态证明先清再发done**，该顺序由源码审查另证。普通 View error/panic 测试也不独立证明 pin counter 归零。

源码1709项、两ELF、模板producer与普通关闭代数、所有日志和1x审计经[独立QA复核](/data1/cpfs-ows-x5e98y2l/qa-independent-review.json)。独立指 artifact 重算而非作者第三方：复核者也写过资源测试。源交接曾误把 no-index diff-check 的正常 exit1 当失败，原说明保留；没有因此运行或替换QA/测量样本。正式16进程全0，唯一[独立checker](/data1/cpfs-ows-x5e98y2l/checker-execution.json) PID/SID1781890 exit0，精确有理数门与[正式原始结果](/data1/cpfs-ows-x5e98y2l/micro-run/results.json)一致。raw SHA `b9ac99ae6cef1b1571edf47fe1a3b3448e6de41f33f3e91d537e00ce91227305`，check SHA `a8d4db3ce5b7ca78ab3bee1e0a6a31f18610f18a9cf33d53a1431d41bed3aeb7`。

正式/checker结束时 source、模板、生产二进制/配置、`/cpfs`和`/mnt/model`挂载守卫通过，私有QA TMP已清，`volumes`空，协议允许 `R/tmp` 空目录存在。

随后用共同的 benchmark-only Go overlay 构建两份独立 test ELF，冻结四格各800万次更新、B/C方向B/C、C/B、C/B、B/C。默认100Hz CPU采样在worker就绪后启动，覆盖更新及立即Sync，包含全部goroutine和邻接计时/采集工作；Stop/drain/Close之后仍做完整RAM、普通关闭/fresh全验。每格N1 probe不采样，诊断共64000008次API、16次invocation、32普通代和8份profile；2x生命周期资格另计6次API、8代、2份profile，不能要求其产生CPU样本。明确重用原已关闭模板，不宣称新独立seed。原冻结源码和正式样本未改，没有补采或改门。

下表为各profile自身的CPU权重。`updateLoop`和`UpdateAttributes`是累积调用路径；后者包含编码、分配、锁与入队。它们不是墙钟占比，不能与内部函数或GC行叠加。

| 场景 | 全部CPU采样权重 B/C，秒 | writer updateLoop 累积 B/C | 前台 UpdateAttributes 累积 B/C |
| --- | ---: | ---: | ---: |
| hot P1 | 15.51 / 14.22 | 45.00% / 36.29% | 36.36% / 44.30% |
| hot P16 | 16.98 / 15.74 | 39.93% / 33.61% | 38.22% / 45.81% |
| wide P1 | 17.02 / 15.19 | 41.48% / 32.19% | 42.42% / 50.82% |
| wide P16 | 19.37 / 16.89 | 42.75% / 31.44% | 38.31% / 48.37% |

这些诊断支持“writer工作减少后，前台工作仍显著”的排查方向，但单份profile不能证明稳定CPU收益，更不能量化锁等待或挽救未插桩吞吐。`encodeEntryMetadata`累积约7.64%–12.01%，`UpdateAsync`约9.76%–15.34%，两者均含内部调用且不是可直接节省比例；更多flat/cumulative行保留在[离线分析](/data1/cpfs-ows-x5e98y2l/cpu-diagnostic/analysis/results.json)。属性准备共享锁加inode分片这一方案已在[旧轮对照](metadata-fuse-cost-validation-20261113.md)测过并拒绝，本轮没有重新包装或复跑它。

CPU工具两次overlay构建、两次资格、八次诊断和十六次离线pprof，共28个直接child均正常退出。父代理观察到外层prepare session86563、diagnostic8592、analysis68165均exit0，见[外层收据](/data1/cpfs-ows-x5e98y2l/cpu-diagnostic/outer-execution.json)。[独立复核](/data1/cpfs-ows-x5e98y2l/cpu-diagnostic/independent-review.json)2419项检查通过，分别核对8份诊断/2份资格profile、audit/日志/SHA、0600、完整fresh和生命周期；未重新执行正式checker。[诊断后资源收据](/data1/cpfs-ows-x5e98y2l/postcpu-final-resources.json)核对冻结源、模板、生产二进制/配置与保护挂载未变，PID/SID无残留，私有tmp/volumes为空。空目录按协议保留。这些是随后独立baseline/XFS工具资格之前的状态，未把准备稿声称为已执行。

用户确认继续使用现有机器；本轮未增加机器、改内核、重启或部署。候选产品未构建/挂载。没有新增三种导出选项、默认值、数据格式或确认边界；未声称完整xfstests、远端一致性或整体XFS目标达成。
