# 当前 SDK / Meta / Data runtime trace 诊断

在干净 `3989bb27c84fefe33cac374847878a90ef1a9efe` 上执行了一次固定 264 文件诊断，全部完整读回、RF3 校验通过，Meta leader 与 Data1 的两份 Go runtime trace 采集和解码完成。**外层额外 preflight 失败后 shell 仍继续启动，完整预检不通过；本轮不授予整体性能或验收 PASS，也不重跑凑 PASS。** [机器记录](multiwriter-runtime-trace-20261203.json)保留真实结果、源码/ELF、控制测试、审计和原错误绑定。

本步只有诊断证据和交接文档，没有生产代码、接口、配置、格式、Sync 或持久化保证变化。已提交的 [Raft 漏唤醒修复](raft-read-peer-retirement-20261203.md)和 [Close 拓扑锁修复](core-linked-close-topology-20261203.md)各自成立；本轮没有证明它们改善整体吞吐。

## 矩阵和版本

单机 loopback 八产品进程：三 weighted Meta、三 RF3 Data、独立 Auth、Gateway，加一份 owned init 和两份 SDK worker。固定 warm 8 + timed 256，raw 4 KiB、chunk 1 MiB、backend Sync、proxy、c1、GOMAXPROCS=2、GOGC=200，无缓存、writeback、metadata backup 或维护任务。Meta 实际 leader 为 meta-3/term1，四次固定全成员观测保持该任期和 ready；没有重启或追加轮次。

所有 1,636 个 Go/根与嵌套 module 输入绑定到干净提交。纯 Go trimpath 产品 ELF SHA256 为 `8c78b7866318885fbd9581f4abd55d12074d7c3b6f4f3f6d01624f60ce923f9e`，共享原版 SDK 为 `7c3764d28b6815ed67cde21bfdb0672732bbc3c0d1e8ed966c11554613ce4d20`；构建记录、module info、执行前后 SHA 均保留。没有产品源码插桩，也没有 SDK trace。

事前独立预算为 `264 × 2000 + 100000 = 628000 < 1000000`，包括覆盖写、瞬态 RF3 路径、逻辑读回、启动/关闭和≤160s稳定后台预留；沿用成功路径源审264units/file并大幅取整。20k startup/close、30k周期、50k额外余量的假设均保留；它不是任意故障下的全部历史 Put 计数。用户口径为每个独立矩阵，历史账本不改。

264 次结果均为实际 `combined/durable_closed`，0 failures，每个文件完整字节读回。每个 Data 有264 payload +264 descriptor，共528新路径/1,140,216字节，三个副本相对路径、长度和 SHA 一致；独审从 SDK payload 算法独立复算数据与原 worker checksum。timed worker 原始窗口为1,422,250,895ns，179.996ops/s只是有 trace 开销的单次观察值，不能与历史或无采样结果作速度比较。包含关闭的整个运行6.697095秒。

## 采样控制和真实失败记录

私有 v1 草稿有两处实际静态缺陷：trace线程报错未及时中断主线程的 SDK wait；`Connection: close` 把 socket 交给 HTTPResponse 后，取消只找 connection.sock 可能无法中断 body read。v1完整源码/PLAN/FREEZE归档在 `draft-v1`，没有启动产品负载。

v2为第一个 trace 错误设置本进程 event+SIGUSR1，主 handler先disarm再中断，cleanup先disarm再回收，迟到信号不影响join。显式connect保留原始socket，8s timer对它shutdown，finally关闭response/socket并join timer。四项独立私有 Python 控制真实exit0：HTTP500和超限约2ms中断owned subprocess.wait，持续slow-body（connection.sock确为空）在8.001741s取消并保留159B partial，迟到SIGUSR1不打断cleanup。假worker、collector、timer、server、socket全部回收、三fixture端口重新bind；这些是脚本控制测试，不是CompactFS或分布式证据。

最终 driver SHA256 为 `022086c8bb3de22696c45aa96d20331c59f8848d7b220d53c7d1d93ff4c339be`；PLAN为 `c270f43b8c8c6441fb4a2d1f1ec08f07339460cfcca747fe42623578f16b1a27`。执行显式绑定干净3989产品/SDK，无自动重跑；live上限120s、cleanup40s、每份trace上限32MiB。32MiB是诊断字节上限，不是文件对象计数。

外层 root 额外扫描把 PID2134391/`fuse.test` 作为 Go test 命中而断言失败；首段命令失败后，shell换行没有阻止依赖的driver继续启动。这是编排错误。运行后该PID为Z/PPid1/FDSize0，但没有运行前状态记录，不能据此声称通过静默窗口预检。原 `ROOT-PREFLIGHT-ERROR.json` 与该状态观察保留；driver内部独立的源码/ELF/PLAN绑定、空间与产品健康检查成功，不能修复外层预检失败。本次只保留这一个诊断，不伪装完整PASS，不追加测量。

后续私有启动门禁已修正并冻结为v2：`subprocess.run(check=True, timeout=...)`预检成功后才扫描和启动，失败或超时均禁止负载；Z/X退出态与活跃Go/test/CompactFS进程分开，未知状态拒绝启动。真实CLI使用`os.execvp`保留原PID/session及上层信号归属；初版`Popen+wait`的中断归属缺口及原7控制归档不改。最终9项Python假命令/假proc控制exit0、1.515403s，包含真实exec同PID、上层wait/reap及预检失败无marker。冻结SHA256为`808935780f600b95efb2f7c93d66f5a900e4bf0faf7c029645f44b9e80741267`；helper/测试/原始日志与控制记录完整绑定在机器记录的`launch_guard_remediation`。这只是瞬时本地扫描，不构成全局排他；两个版本均未启动真实CompactFS负载，不能追认本轮预检PASS。

## 解码观察与解释范围

两collector各请求一次 `/debug/pprof/trace?seconds=2`，实际Go1.26二进制格式，均200/完整EOF、timer/thread/response/socket全部退出。Meta trace1,514,905B，SHA256 `1cd2f902dc76166402a82662d20dd713fe84cd48e6de940deffb4b2f68e00f00`；Data1 trace225,197B，SHA256 `93841727fcd69c58926c9f8547a7a5261ec5a5327b514b551635e7d9f81a0703`。

原SDK纳秒窗口与HTTP请求墙钟分开保留；两请求窗口覆盖整个timed窗口，末尾分别多581,800,111/577,374,643ns，包含full-readback/idle及采样开销。HTTP边界不是服务端runtime事件的精确起止。

停止并join产品后，root实际运行 `go tool trace -pprof=syscall|sync|net` 完整解码两trace（6条），再用精确产品ELF导出6份pprof top，12条命令均exit0；另从相同trace导出两份sched和top，4条命令exit0，无新workload。

| 聚合观察（ms，pprof输出取整） | Meta leader | Data1 |
| --- | ---: | ---: |
| syscall delay总和 | 311.39 | 134.67 |
| `fdatasync` / `fsync` | 179.71 | 79.05 |
| goroutine ready-to-run delay总和 | 186.31 | 3.78 |

Meta syscall栈包括bbolt Commit/Authority apply/native WAL suffix/Raft持久化与RPC writer；Data包括Local PutImmutable/ImportFile/目录Sync，确认真实Sync仍在。sync/net大量样本是常驻协程、长连接空闲读、后台等待和trace自身2s sleep。这些数值跨并发goroutine累加，不能相加、相除得到单次ACK壁钟占比。sched按唤醒栈归因，不能把 `context.cancel` 等栈的归因数值说成该函数自身CPU耗时。当前证据支持下一步检查Meta quorum/RPC/应用WAL调度路径，尚不能将某函数认定为整体性能差距的唯一原因或宣称提速。

## 独审和文档验证

唯一 `ONE-AUDIT.json` SHA256为 `d75f0248053868b602d9bf7877bce5c13a6a0e75298681910fbf636d17cbc4d4`，102份artifact绑定。审计独立确认所有11原PID/进程组消失，14端口再次实际bind；随后才使用两种既有只读helper各一次，没有重新编译或启动产品。21DB前后整文件SHA/size/inode一致，保留KV11,021；每Meta Authority1,134、Raft1,135（含1noop），链与native水位一致。Tx.ID/保留KV不是历史覆盖Put次数，停机分库视图也不是在线分布式快照。

审计状态明确 `DIAGNOSTIC_INTEGRITY_CHECKED_WITH_EXTERNAL_PREFLIGHT_FAILURE`、`overall_performance_or_acceptance_PASS=false`。源码/文件/进程完整性已核对与外层预检失败同时保留，没有把脚本控制、kernel单测、SIGKILL或本机loopback冒充跨机/掉电/正式性能资格。

文档提交前重跑相同1,636Go/module输入的以下命令，CGO=0/GOWORK=off、短disk2 TMPDIR：

| 命令 | exit | 秒 |
| --- | ---: | ---: |
| `go test ./...` | 0 | 2.099673 |
| `go vet ./...` | 0 | 0.607707 |
| `go build -trimpath -o bin/compactfs .` | 0 | 1.348063 |

测试复用Go缓存；本步无Go变更，相关fresh normal/race由前一3989修复记录覆盖，没有重跑硬件基准。所有运行数据/trace/DB/凭据留在隔离disk2；不触碰`/data1`、用户服务或engine2。下个实际矩阵使用已通过假命令控制的依赖门禁，仍需真实预检；本轮原失败不变。继续基于绑定当前源码的局部反例和测量选择优化；原正式旧/新差距、HashiCorp产品initdone/全成员转换证明/release intent/部分授权重试/fenced rollback、RAID在线重建、跨机与掉电仍OPEN。
