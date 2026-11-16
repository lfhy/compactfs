# FUSE EAGAIN 冷回调筛选（2026-11-16）

**组件确实减少分配，但真实FUSE未过采前采用门；运行时和共同测试均未合入。** CREATE P1配对中位+0.916%、6/6胜；P16+0.418%、4/6胜，均低于3%门。candidate/XFS配对吞吐仍仅19.03%–48.71%，整体目标未达。完整原值/配对、来源与哈希见[JSON](metadata-fuse-eagain-screen-20261116.json)。

候选只把 `third_party/go-fuse/fuse/fusefd.go` 的 RawConn 回调移入 EAGAIN helper；正常阻塞 `read/writev` 不再与冷回调共用结果局部变量。写回退另复制 iov 切片头，底层字节仍借用到同步 RawConn 返回。请求/缓冲归还、FD 引用、errno/EINTR 由本轮实际共同测试与静态审阅分别核对；`ReadResult.Done`、其他未覆盖的关闭分支、WAL 与确认路径保持原代码，具体范围如下。

## 线索与证据层次

[当前 8 核诊断](/data1/compactfs-mutation-profile8-GrbBRj/diagnostic.md)及[JSON](/data1/compactfs-mutation-profile8-GrbBRj/diagnostic.json)覆盖同一冻结 baseline 的六个 native/raw4MiB、每格 100k CREATE/UNLINK/RENAME 样本；Go 1.26.0 默认 Green Tea，daemon/helper CPU8–15、实际 GOMAXPROCS8。CREATE P1 后台 `gcBgMarkWorker` 累计约 9.83%，不是全 GC CPU、API wall 或可直接节省比例。worker/assist 栈 union 约 2.37%–11.59%，累计函数相互重叠，不相加。

该 daemon CPU profile 不包含外部 helper 的 CPU。其 30 秒采集墙钟窗口跨越 helper 启动、格式化、时钟/latency/JSON 阶段，故 daemon 样本可能混入这些阶段的响应、后台任务与 idle 尾部；它不是纯 API 活跃区间。自然 allocs 有发布滞后/采样误差，`readRequest.func1` 等小对象估计只支持检查逃逸，不证明 EAGAIN 被执行。旧实际 GOMAXPROCS96 的 profile 不作这轮因果或性能基线。

必须分别回答：编译器是否去掉热路径逃逸；真实相同传输入口是否减少对象/字节；完整 FUSE 是否通过预声明门。任何局部分配下降都不直接等于元数据引擎、Green Tea 或 XFS 收益。

## 已完成资格

从 clean `963830d46186459af57b5ca1403fb154f4e3cc53` archive 构建两树，唯一源码差异为 `fusefd.go`，patch SHA `8e436e72569f142e6a554aebd918af0ae037c9dcae72a46912fc0d18f3995710`。每树1571项完整清单含共同测试，564项 runtime 清单覆盖归档非测试 Go/mod/sum，不扩展为全部缓存依赖源码清单。Go1.26.0、CGO0/GOWORK off、trimpath/buildvcs=false；base ELF `5846eaaf…c1d15`，candidate `114ce4e4…38bc2`。诊断来源 c0af2fa 与本次archive来源分别记录；本次base ELF与该诊断相同，完整身份见JSON。

纯库 `-m=2` 输出显示热 read 的 n/readErr、热 write 的 n 不再上堆；iov仍泄漏底层内容，不能声称payload绝不逃逸。EAGAIN helper内结果局部/回调和写packet头数组仍可分配。六对AB/BA、48行真实阻塞socketpair组件结果，全部24配对的分配门通过：

| 组件 | B/op baseline→candidate | allocs/op baseline→candidate |
| --- | ---: | ---: |
| Read64 | 48→24 | 3→1 |
| Read256 | 48→24 | 3→1 |
| Write2 iov | 56→0 | 2→0 |
| Write3 iov | 88→0 | 2→0 |

计时包括完整send/receive、状态、request归还和payload比较；这些是正常阻塞路径的组件分配，不能按组件ns/op推出FUSE吞吐。第6对candidate的即时post-Popen affinity快照为[0]，其他11次为8–15；与taskset应用前观测一致但未记录executable阶段，不能证明原因或该bench全窗CPU mask。独立普通/race环境测试实际8–15/GMAX8通过；全部样本保留，不补跑。

共同传输测试每树普通11叶通过、race count10各110叶通过（两树合计220个race叶通过事件），均无skip/fail。覆盖真实EAGAIN读64/256、满队列vector写、cerr前/后优先、合成EINTR整次重试、blocking pipe和close等待/关闭准入。其未直接测试真实FD号复用、ReadResult.Done恰一次或EOF/短header错误；这些未改路径只保留静态所有权核对，合成错误不证明真实partial syscall+EINTR。

| 候选QA | 通过叶 | Skip叶 | 通过/Skip包 |
| --- | ---: | ---: | ---: |
| 全模块+显式vendored fuse/fs | 2309 | 30 | 52/11 |
| Race vendored fuse/fs+export/fuse | 192 | 27 | 3/0 |
| COMPACTFS_TEST_FUSE=1、^TestMounted | 174 | 0 | 1/0 |

以上按原始go test JSON排除父组独立复算，含父组的PASS事件分别2624/224/210。最后一行26顶层测试通过，不含TestNegativeDentryCache，也不是完整xfstests。vet及双方产品构建通过。资格末负载11:17:11.323334 UTC后终态为exit0、自有进程组为空、所查host namespace mountinfo精确恢复；这不代替后续smoke/formal资源终态。原始命令/skip名单、哈希和独立审计见JSON。

## 正式FUSE/XFS结果

独立smoke为32文件、18样本/36代/72份manifest，全部通过，不进入正式统计。正式11:23:00.657482–11:43:19.625268 UTC，108样本全部零错误；六个三系统全排列使每系统各位置两次、每对先后3:3。

预声明正式门：CREATE P1/P16 的六个 candidate/base 逐 block 比值的算术中位数均 >=1.03，且各至少 5/6 严格胜；UNLINK/RENAME 四格各 >=0.97，并须全部正确性/来源/资源审计通过。这是候选筛选门，不是自动采用或 XFS 等效门。

B=baseline，C=candidate；吞吐为六样本中位，CV为样本标准差/均值。配对变化为median(C_b/B_b)−1，ROM为median(C)/median(B)−1。

| 动作 | P | B ops/s | C ops/s | XFS ops/s | CV B/C/XFS |
| --- | ---: | ---: | ---: | ---: | --- |
| CREATE | 1 | 17,699 | 17,823 | 76,002 | 0.24%/1.05%/1.08% |
| CREATE | 16 | 20,632 | 20,460 | 78,684 | 2.97%/3.95%/0.53% |
| UNLINK | 1 | 36,019 | 36,211 | 106,313 | 2.31%/1.50%/0.77% |
| UNLINK | 16 | 32,093 | 32,244 | 66,474 | 0.44%/0.72%/0.56% |
| RENAME | 1 | 18,712 | 18,925 | 99,411 | 2.11%/1.89%/1.18% |
| RENAME | 16 | 18,683 | 18,934 | 80,429 | 0.65%/0.37%/1.00% |

| 动作 | P | 配对变化 C/B | 胜/6 | ROM变化 C/B | paired B/XFS | paired C/XFS | 门 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| CREATE | 1 | +0.916% | 6 | +0.701% | 23.29% | 23.53% | 失败 |
| CREATE | 16 | +0.418% | 4 | -0.835% | 26.20% | 25.98% | 失败 |
| UNLINK | 1 | +0.340% | 3 | +0.535% | 33.83% | 33.95% | 通过 |
| UNLINK | 16 | +0.690% | 5 | +0.469% | 48.28% | 48.71% | 通过 |
| RENAME | 1 | +0.619% | 4 | +1.139% | 18.75% | 19.03% | 通过 |
| RENAME | 16 | +1.392% | 6 | +1.339% | 23.34% | 23.66% | 通过 |

P1六对小正值完整保留；P16配对+0.418%与ROM−0.835%不挑一项。其他四格过控制门不能抵消CREATE失败。

API p95是六个helper窗口各自p95的中位数，不是合并全部操作的p95。后续entries目录fsync-only独立计时；下表单位均为µs，open/fsync/close总窗及guard/root屏障另存JSON。

| 动作 | P | API p95 B/C/XFS µs | 后续目录 fsync B/C/XFS µs |
| --- | ---: | --- | --- |
| CREATE | 1 | 63.21/62.61/14.45 | 30.91/21.17/109,897.65 |
| CREATE | 16 | 882.68/874.23/136.34 | 23.83/22.63/112,709.04 |
| UNLINK | 1 | 31.26/31.25/9.58 | 22.88/20.68/135,756.30 |
| UNLINK | 16 | 520.13/518.81/1,496.49 | 24.27/21.76/143,416.43 |
| RENAME | 1 | 58.05/57.76/11.05 | 21.92/24.32/105,664.84 |
| RENAME | 16 | 1,291.54/1,267.13/1,146.79 | 27.08/29.01/107,260.67 |

正式每格100k空文件，CREATE/UNLINK/RENAME×P1/P16，共108样本、216个FUSE挂载代、432份完整manifest。独立审计通过28,802,160字段行、432次alias与108次hardlink guard；648次fsync、865命令、日志SHA及seed→before/post→reopen精确字段通过。终态自有进程组/挂载/daemon为空，16项冻结输入与所查namespace的mountinfo不变。root另复算全部API算术/配对/ROM/胜数，不自称重实现完整字段oracle。

API 计时是冻结 helper 的 create-close/unlink/rename 返回，包含格式化/时钟/latency/启动等成本；后续目录 fsync 独立记录，不拼成逐次持久吞吐。FUSE seed→测量→验证三代普通 close/reopen，完整字段、inode alias 与硬链接 guard 必须通过；普通 close 可能 Sync，不能证明 fsync-only crash 或断电恢复。XFS 始终挂载、只重开路径/FD，不声称冷缓存同等。

空文件不走数据压缩；baseline/candidate 两份 FUSE 配置的 raw/4MiB/local-worker/writeback=false、kernel metadata cache、权限和 TTL 一致，XFS 挂载选项另存 JSON。CPU8–15/GOMAX8，控制器 CPU0；保留后台用户工作，不能称整机独占。相邻 NumGC/CPU/协议计数不是 API 精确 GC CPU；时间戳 outer realtime 门保留 coarse clock/clock step 限制。无远端/共享写或完整 xfstests 外推，也不改变生产挂载/部署。

最终决定：拒绝候选，不更改运行时、确认边界、部署或现有挂载。3%是采前候选采用门，不能代替XFS目标；分配下降和小正值保留，仍存在的逐格XFS差距不省略。

[正式独立摘要](/data1/compactfs-eagain-fuse-jeubhopy/formal/independent-audit/summary.json)、[采前门结果](/data1/compactfs-eagain-fuse-jeubhopy/formal/candidate-gate.json)、[root算术审计](/data1/compactfs-eagain-fuse-jeubhopy/root-arithmetic-audit.json)与[源码/构建记录](/data1/compactfs-eagain-qualification-eiy8ow5j/validation/build-record.json)由配对JSON绑定完整SHA。正式raw report SHA为 `857f6557c8308322134d4bbcd646689cd548f8bf6d032a4986dce5e3a5549e36`；独立summary为 `c8a32820ddbde83a407d2cb86e88b38bb96ead17c4142f53af02278a23f201e3`。
