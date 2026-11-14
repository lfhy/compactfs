# Native 有界覆盖发布筛选（2026-11-14）

候选未采用。无显式长期 View 的四个 native 属性更新格，API 与含终端 Sync 的总耗时全部未达到至少5%的改善门槛，B/op 至少减少64的门槛也全部失败。十个控制格、全部逐对上限、窗口、正确性和资源守卫通过。主线只保留共同回归与基准，不合入四份运行时文件；没有候选产品 CLI、FUSE/XFS、xfstests、生产部署或整体目标达成。

全部112行、14格、56配对、源码/ELF/模板及失败历史见[JSON](metadata-native-overwrite-validation-20261114.json)。正式原件为 `/data1/cpfs-ow2-7eq5kwak`，旧失败 cohort `/data1/cpfs-ow-0685pnh0` 保留，二者样本不混合。

双方基于 `de2211d`。候选在真实 commitUpdates 尝试中暂存最多256次已存在键 Put 的有序点编辑，公共 Put 仍复制输入并保留原全部 WAL 操作、预算、CRC 与序号。新键、Delete、迭代或第257次 Put 物化原 COW 并持续回退；同步回调拒绝后，余组也按原 COW 重做。没有删减校验、队列、重试、取消、poison、Sync/Close 或格式边界。

候选的全局 active View 计数与根捕获同受 mu 保护，回调退出 defer 解除租约。WAL 全部写入及必要 SyncAlways 成功后，发布锁内再次确认没有 View，才替换已定位节点的 value；有读者则在锁外构造 COW，再发布新根。准备阶段“已知有读者”只作跳过 overlay 的提示，不能代替发布重查。基线 owner 已在同一 attempt 的多个回调间复用私有节点，不能假设每 Put 全路径 COW。候选点编辑暂存每项32字节、从nil append增长，编译诊断显示暂存与attempt逃逸；这些新增成本只是源码线索，没有 allocation profile 或批分布证据，不能作为失败的实测归因。primary 的真实属性回调只有一个 Put、无 Get，collector至多256，查询map和超256回退不解释这些格。本轮未测 RSS、长期版本保留或各回退路径命中率，不能由预期少建 AVL 节点推断收益。

主线仅增加/调整四份共同工具：`native_overwrite_test.go` 通过公共事务覆盖 WAL 写入期间进入旧 View、跨两次共享子树发布、View error/panic 后继续操作、小/大组 Get 与输入所有权、跨回调值、嵌套 Range/ForEach/Buckets、256/257/300写及 SyncAlways 失败的旧态/完整未确认帧重放。ViewExit 黑盒只证明公开操作能继续，不独立证明内部 reader counter 已回零；defer 源码与 race 是另层证据。

`attributes_queue_bench_test.go` 保留原八格的名称、种子、worker、计时及后验逻辑，通过共享 helper 新增四个 native held-View 控制。公共 View 在计时前进入，跨 worker join 和立即 Sync；同一事务在计时外解码、核对完整旧 seed 与 VolumeID，释放后才普通关闭。`native_overwrite_bench_test.go` 新增真实公共 Namespace Create→Unlink 的 P1/P16 两格。`native_commit_encode_bench_test.go` 的原12格假 Write/SyncNever fixture 改为整个循环持有公共 View，避免重复 fixture 被原地发布修改；它是 COW 控制，不能证明无读者快路径或真实磁盘提交收益。

完整100k文件 Namespace，99999空文件加一字节 raw-ref/xattr 元数据哨兵，无 backend 数据吞吐。属性更新 hot1024/wide100k 使用互不重叠的 worker 目标分区，交替 Mode；保留 mtime/atime，ctime 取最后成功公共返回并限制在 API UTC 窗内，其余字段独立于种子。种子由本轮 baseline 测试 ELF 经公共 Save/Sync、native Compact、普通关闭与 fresh 全验生成，producer SHA 硬绑定；每次普通复制已关闭同引擎模板到独占新卷，校验 SHA/卷 ID，不硬链接、不原地打开模板。

cycle 每 worker 使用独占、计时前生成的固定新名字，成功 Unlink 后才能复用；每轮一次 Create 后一次 Unlink，无 mutation retry。b.N、标准 ns/B/allocs/op 及 API/Sync 分量都按一个 cycle，额外记录两种调用各 N 次、实际 API=2N 与 `api-operations/op=2`。Sync 后独立核对 allocator=100002+N、100k seed 全字段、完整 dentries、无额外 inode/孤儿。root 的 mtime/ctime 仅有 API 时间范围 oracle，其他 root 字段仍独立核对；fresh root 全字段须等于 RAM，但不把观察到的快照当作独立的最后写入时间 oracle。

默认 SyncInterval50ms，计时从 parked worker 放行前开始，全部 join 后立即 Sync，中间无验证间隙；总耗时包含这两阶段，后验全字段、普通 Close/fresh 同卷重开在计时外，每调用两代。P16 总墙钟摊销不等于单请求延迟，末尾一次 Sync 不等于每操作 fsync。复制文件执行同步但未同步目的目录，不声称副本抗崩溃；whole-process rusage 含复制/验证/重开，只作观察，不当 API CPU。

环境为本机 Linux6.12/Xeon Gold6336Y、`/data1` XFS、Go1.26、CGO0/GOWORKoff、CPU0–7/GOMAXPROCS8、默认 GC。无额外 forced GC、profile、drop-cache 或并发压测；Go testing 框架仍在 fixture 前 GC，亲和范围不是 CPU 预留。

四对位置顺序 B/C、C/B、C/B、B/C，每个 side-position 先 attributes 再 cycles，合16个 fresh进程。attributes 原八格+held四格各固定400万更新；cycles两格各固定50万 cycle。正式112行、含 N=1 框架 probe 的224次调用、448普通代；属性384000096次 API，8000016个 cycle 对应16000032次 API，合400000128次 API。两组单位分别保留，不计算混合单位吞吐。种子4代、两侧各14格1x资格合28 units/32次 API/56代另列，不能加入正式分母。

采前门槛：四个 primary native 格的 C四样本中位/B四样本中位，API和总耗时均≤0.95，B/op≤B−64且 integer allocs/op≤B−1；bbolt四格和held四格双时间≤1.03、B/op≤B+8、allocs不增；cycle两格双时间≤1.03，B/cycle≤B+256、allocs/cycle≤B+2。所有56配对双时间≤1.10、正式 API窗≥1秒，正确性和资源守卫同时通过。任一失败停止，不补采、不改 N/门槛或仅按分配采用。

下表均为各侧四样本中位；变化为 `(C中位/B中位−1)×100%`，不是逐对变化的中位。属性格每 op 为一次更新，cycle格每 op 为两次 API 的 cycle；小数 B/op 来自四样本中位，不代表单次半字节分配。完整未舍入值与全部配对保留在 JSON/原件，门槛按精确 audit 纳秒及有理数计算。

| 场景 | 总ns/op B→C | API ns/op B→C | Sync ns/op B→C | 总变化 | API变化 | B/op B→C | allocs/op B→C | 联合门 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| native-hot1024-P1 | 891.894→881.801 | 891.613→881.665 | 0.175170→0.191721 | -1.132% | -1.116% | 684→679 | 9→8 | 失败 |
| native-hot1024-P16 | 881.474→919.160 | 881.307→918.991 | 0.235262→0.134438 | +4.275% | +4.276% | 656→678 | 8→8 | 失败 |
| native-wide100k-P1 | 956.095→997.177 | 955.826→996.994 | 0.268302→0.117589 | +4.297% | +4.307% | 686→686.5 | 9→8 | 失败 |
| native-wide100k-P16 | 1032.984→1071.197 | 1032.755→1070.974 | 0.206425→0.222529 | +3.699% | +3.701% | 696→686 | 9→8 | 失败 |
| bbolt-hot1024-P1 | 860.492→856.585 | 860.261→856.373 | 0.211297→0.207593 | -0.454% | -0.452% | 616→616 | 10→10 | 通过 |
| bbolt-hot1024-P16 | 832.367→840.066 | 832.184→839.922 | 0.182199→0.185032 | +0.925% | +0.930% | 591→592 | 10→10 | 通过 |
| bbolt-wide100k-P1 | 897.466→904.294 | 897.296→903.835 | 0.330642→0.458819 | +0.761% | +0.729% | 620→620 | 10→10 | 通过 |
| bbolt-wide100k-P16 | 1019.611→1018.352 | 1019.104→1017.865 | 0.506074→0.456728 | -0.123% | -0.122% | 737→737 | 10→10 | 通过 |
| native-held-hot1024-P1 | 895.829→897.846 | 895.594→897.555 | 0.235018→0.205434 | +0.225% | +0.219% | 684→685 | 9→9 | 通过 |
| native-held-hot1024-P16 | 886.229→887.874 | 885.938→887.681 | 0.240916→0.208541 | +0.186% | +0.197% | 656→656 | 8→8 | 通过 |
| native-held-wide100k-P1 | 952.143→958.799 | 952.011→958.567 | 0.169353→0.160050 | +0.699% | +0.689% | 686→686 | 9→9 | 通过 |
| native-held-wide100k-P16 | 1038.555→1040.615 | 1038.349→1040.537 | 0.243190→0.098342 | +0.198% | +0.211% | 696→697 | 9→9 | 通过 |
| native-create-unlink-P1 | 4443.806→4465.347 | 4440.491→4462.785 | 3.688772→2.700080 | +0.485% | +0.502% | 3868→3866 | 48→48 | 通过 |
| native-create-unlink-P16 | 4621.931→4654.995 | 4619.406→4652.554 | 2.719874→2.498364 | +0.715% | +0.718% | 3863.5→3854.5 | 48→48 | 通过 |

四个 primary native 的 B/op 差为−5、+22、+0.5、−10，均未达到−64；integer allocs/op 分别−1、0、−1、−1，也不能挽救联合门。hot P1 的约1.13%小收益完整保留，其余三格约3.70%–4.30%回退。十个控制格通过不等于“零成本”；例如 bbolt hotP16 第四对可超过3%，原门槛限制的是四样本中位≤1.03，逐对上限另为1.10。

最坏逐对为 native hotP16 第一对 API C/B=1.0657965784398722；最短正式 API 为 cycle P1 第三对 baseline2.218710807秒。全部逐对上限与窗口通过。独立 checker 逐行解析112份 stdout行和224条 audit，精确重算14格/56配对，与原始结果一致；原 runner 与独立重算均 gate=false。没有由分配下降或假定 COW 占比换算 FUSE 收益。

旧 QA1 实际 exit1：baseline 的四个 held 格在更新前因 root attributes changed 失败；原八格和cycle的小调用已执行并保留，candidate工具资格及正式采样尚未执行。原因是生产 decodeEntry 对零 Chunks 返回非nil空 slice，而公共 Namespace.Snapshot 经 cloneEntry 归一成nil，严格 DeepEqual 比较了不同表示，不是 Parent 或运行时快照损坏。新 cohort 仅将共同 held 验证改为 cloneSnapshot(snapshot)，在 ResetTimer 前/StopTimer 后沿公开表示归一，完整字段检查未删；四份候选 runtime 和全部门槛逐字不变，旧源/日志/seed不覆盖，未把工具修正称为性能重采。

新 QA 实际17命令全成功：B/C meta普通/race各684叶PASS/1skip（777PASS事件）；候选目标普通/race各30轮360叶PASS（420PASS事件）；候选全仓2258叶PASS/29skip（2567PASS事件，50包）、vet、两测试ELF、两escape分析、两侧commit12格1x、baseline种子及两侧14格1x通过。叶数按所有已知后代前缀排除父事件，含名字自带 slash 而无中间事件的情况；重复轮按实际终态事件计，不是独立测试数量。独立 QA 复核不继承旧失败 cohort 的 PASS。

正式进程实际 exit0，独立 checker 唯一执行 exit0。[最终资源检查](/data1/cpfs-ow2-7eq5kwak/final-resource-check.json)核对1709本轮及1706旧失败冻结输入、两ELF/模板、54个已记录子进程均消失且SID空、全部私有TMP已移除/volumes空、生产二进制/配置和 `/cpfs`、`/mnt/model` 原始挂载不变。独立的是从原始 artifact 复算，不是工具作者独立；相关审阅者也编写共同工具。主线复验另行实际 exit0：[main-validation/result.json](/data1/cpfs-ow2-7eq5kwak/main-validation/result.json)记录 CGO0全仓2258叶PASS/29skip（2567PASS事件）、CGO1 meta-race 684叶PASS/1skip（777PASS事件）、vet和trimpath构建 bin/compactfs 全部通过，独占TMP已清理。[main-integration.json](/data1/cpfs-ow2-7eq5kwak/main-integration.json)确认全部777份Go源码与本轮baseline逐字一致；该构建属于保留原运行时的主线产品复验，非候选产品或部署。

主要外部证据为 [正式原始结果](/data1/cpfs-ow2-7eq5kwak/micro-run/results.json)（SHA `a59a0c14953e319cefaaaf64817e26d546cac83e84b4e1d7432f2b81f28a4965`）、[独立重算](/data1/cpfs-ow2-7eq5kwak/micro-independent.json)（SHA `423f88e70b28f599145eb08f324e6accfd28c8db9cbebda92ff33d3a6eee1c41`）、[新QA](/data1/cpfs-ow2-7eq5kwak/qa-01/result.json)、[独立QA](/data1/cpfs-ow2-7eq5kwak/qa-independent-review.json)和[旧失败QA](/data1/cpfs-ow-0685pnh0/qa-01/result.json)。主线仍保留原 immutable/COW 发布，不新增全局 View 租约或点覆盖；本轮未构建候选产品，组件结果没有FUSE/XFS、远端一致性或生产部署结论，整体目标保持未达。
