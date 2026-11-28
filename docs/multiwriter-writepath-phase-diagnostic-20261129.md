# Multi-Writer 写路径阶段诊断（2026-11-29）

本次把等待范围定位到实际 RPC 调用区间：c1 的最大单项为 `direct.publish_commit`，c8 每个 worker 的最大单项均为 `direct.begin`。WriteAt 未归因独占仅占各自操作区间并集的 0.293% / 0.057–0.073%。这支持继续细分服务端请求阶段，尚不能区分锁、Raft、Sync、网络或调度等待；历史 [20.5397 倍写差距](old-singlewriter-qualification-8cd3639.md)仍 OPEN。

## 来源与范围

产物根目录为 `/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts`（下称 D）。产品独立构建自 clean detached `dc2205610cd9f5d39a1dbca3b603a55bca81522f`，Go/module 1417 输入 canonical SHA `fde430a9ea62cf1d9fbdf1ca6ac0e9386d2dd43819aa90e121cd1a5d1715689b`。私有 SDK 的 1420 输入为 `d01cffa72e38dbee0df18693132055e6620b35cfcc6bda30479e4f97a6c622c8`；完整源码、补丁、实际构建 argv/env/log 和 buildinfo 留在 D。

| 实际构建产物 | SHA-256 |
| --- | --- |
| `D/product-compactfs` | `b3547e39aff5cbdeec70ce4e4e7227d5c9b32f2216c98467dec69a5e8c90a5ff` |
| `D/private-sdk-client` | `1e99b460a4ad1e266e1cc3bd4455e3e4f21b0e360852c7d1b3fd7a98541337b2` |
| patched SDK client 源文件 | `91e8efcda6acb8662a2958b9b99311f0139f0d4f680956f1adf0bf5d3d122113` |

两个 ELF 均为 Go1.26.0 / CGO0，实际没有嵌入 VCS revision；由 clean Git、源码清单、构建记录与 ELF SHA 显式绑定。producer 的 `client_source_sha256` 已指向 patched SDK，不能用 clean 产品树同名脚本冒充它。

本步主树 parent 为 `4955b0a`；其原有 730 个非测试 Go/root module 输入与 dc22056 全部 blob 相同，另有已提交的 build-ignore 离线工具。私有插桩只存在 D/checkout，未引入主树生产 API、wire/卷格式、Sync、quorum 或 RF3 变化；此前的 core 测试修复和 journal 工具不等于重新绑定当前 HEAD 的性能资格。

## 固定执行与真实环境

先冻结源码/ELF/定向测试和 runtime admission，再执行 c1、c8 两例，各 64 warmup + 1000 个测写文件 + 1000 次完整字节读回及 16 次原 SDK 抽查。文件 4096B、raw、chunk 1MiB，原定盐与数据生成不变；`CreateData → WriteAt → Sync(true) → Close` 保持原确认和错误语义。三 weighted Meta 等权、priority 100/80/60，三独立 RF3 Data、独立 Auth 与 Gateway，业务经 Gateway proxy。

实际为同宿主 pve30.ihep.ac.cn / loopback，多进程；Linux `6.12.0-211.73.1.el10_2.x86_64`、双路 Xeon Gold 6336Y、96 logical CPUs。Go1.26.0、GOWORK=off，产品与 SDK CGO_ENABLED=0；运行 GOMAXPROCS=2/GOGC=200。工作数据全部在 disk4 的 D，实际挂载 `/dev/nvme0n1` / XFS；TMPDIR=`/srv/compactfs-xfs/disk4/tv32`，GOCACHE 复用 disk4 既有隔离 cache。共享用户负载与缓存保留，未 drop cache、未写 `/data1` 或停止用户服务。

原 v1 coordinator 退出 1：`glob('worker-*.json')` 同时纳入 `worker-0.json.private-spans.json`，导致 writer inventory verifier 失败。此时 c1 producer 已退出 0、写入/全读零失败，c8 尚未启动。原终态、日志和输入完整保留。v2 只修数字 worker 文件选择及独立输出/准入衔接，重新验证保留的 c1、首次执行原定 c8，最终退出 0；没有重跑 c1 或追加样本。

## 私有插桩验证

只在 measured worker 启用 `CPFS_PRIVATE_PROBE=1`，sidecar 为原 result 路径加 `.private-spans.json`。operation/API/logical RPC/physical RPC/三 PUT 使用本地私有 context 关联；无 root 的 warmup/read/setup 不捕获。内存有界，结束后才写附件，不在热路径输出日志。原 abort 的 Background+5s context 和忽略错误语义保留，只有带 caller parent 的 cleanup 等待可观察；本轮没有 cleanup span。

独立 AST 比较确认六个原函数体/原业务语句保持；最终目标测试 normal/race 各 21 RUN=21 PASS、0 SKIP，SDK helper、affected vet、纯 Go 构建通过。较早完整受影响三包 normal/race 已通过，最终源只有 label 容量 guard 收紧及附件名保持。原 AST auditor 首次编译失败与错误 VCS stamp 断言均保留，不把修正后的审核回填旧失败。

9 个 SDK process 总容量 45,024，实际 38,000 spans / 2000 个测写 root，全部 result=ok。每文件严格 1 root + 4 API + 5 logical RPC + 6 physical RPC + 3 PUT，六个 physical method 各一次；共 2000 次 Sync API/physical RPC、6000 次 PUT，无额外失败调用。独立分析重算所有进程的并集、嵌套和 WriteAt 独占，输入 SHA 前后不变。61 项独立 runtime 摘要检查无失败，范围为已有 JSON/log/span/owner 记录核对，不代替重扫全部源码、ELF、DB 或 payload。

## c1：单 SDK process 的区间并集

1000 个根操作互不重叠，并集 **8.707411084s**。下表每项为该进程同类区间并集；API 包含内部 RPC/PUT，不得相加嵌套类别。

| API | 次数 | 并集秒 | 占本进程根并集 |
| --- | ---: | ---: | ---: |
| CreateData | 1000 | 1.321723 | 15.179% |
| WriteAt | 1000 | 5.993884 | 68.837% |
| Sync | 1000 | 1.063668 | 12.216% |
| Close | 1000 | 0.327023 | 3.756% |

| physical RPC | 次数 | 并集秒 | 占本进程根并集 |
| --- | ---: | ---: | ---: |
| `create_data` | 1000 | 1.319843 | 15.158% |
| `direct.begin` | 1000 | 1.265802 | 14.537% |
| `direct.prepare` | 1000 | 1.095913 | 12.586% |
| `direct.publish_commit` | 1000 | 2.516760 | 28.904% |
| `file.sync` | 1000 | 1.061831 | 12.195% |
| `file.close` | 1000 | 0.325962 | 3.744% |

全部 physical RPC 并集 **7.586112331s（87.122%）**；3000 PUT 并集 **1.086418259s（12.477%）**，三个副本并行调用的累计时长 3.086729456s 不能当 wall。WriteAt 减其直接子 span 并集后仅 **0.025480178s（根并集的 0.293%）**，此残余不等于 CPU 时间。

## c8：八个 SDK worker 各自计算，再列 min/max

每 worker 为 125 个互不重叠根操作、2375 spans、375 PUT，根并集范围 5.952374257–6.117815136s。以下两列分别对八个 worker 的独立结果取 min/max；两列极值不必来自同一 worker。没有把八进程累计相加当 wall 或占比。

| 阶段 | 每 worker 并集秒范围 | 占该 worker 根并集范围 |
| --- | ---: | ---: |
| API CreateData | 1.040260–1.261419 | 17.158–20.744% |
| API WriteAt | 3.499228–3.703088 | 57.546–61.434% |
| API Sync | 0.557384–0.680247 | 9.363–11.123% |
| API Close | 0.646310–0.728459 | 10.623–12.015% |
| RPC `create_data` | 1.039955–1.261115 | 17.153–20.739% |
| RPC `direct.begin` | 1.297695–1.441330 | 21.230–23.568% |
| RPC `direct.prepare` | 0.923559–1.093604 | 15.188–18.031% |
| RPC `direct.publish_commit` | 1.041700–1.111729 | 17.027–18.674% |
| RPC `file.sync` | 0.557093–0.679978 | 9.358–11.119% |
| RPC `file.close` | 0.646161–0.728272 | 10.621–12.012% |
| 全部 physical RPC | 5.792018–5.959209 | 97.184–97.416% |
| 三 PUT 并集 | 0.150060–0.165505 | 2.491–2.722% |
| WriteAt 未归因独占 | 0.003454–0.004464 | 0.057–0.073% |

RPC 区间包含客户端 framing、transport/调度、服务端执行与响应等待，尚不能把这些数字称为服务端 Sync、锁或物理盘占比。下一步优先细分 `direct.begin` 与 `direct.publish_commit` 请求阶段；私有 SDK 证据不构成生产优化采纳。

## 停止态、RF3 与预算

两例原 producer 的 `cleanup.still_running_owned` 均为空，且无 `cleanup_errors`；停止后 reader 各退出 0，每例校验三 Meta 共 12 个 DB（两例累计 24 个 DB） 的完整 Authority/Raft 归一应用链、DomainApplied 和 namespace/placement native marker，读前/读后 SHA 绑定。每例 5455 个 logical Authority entries，Tx.ID/scalar reference difference 只观察，不推断实际 Apply 分组。reader 不检查全部业务 KV 或建立跨库原子快照，其单库 ReadOnly 锁及 producer cleanup 不 fence 后来的 writer。

另一次 **UTC 2026-11-28 19:43:17.448583** 的单 cut 观察未见本 D exact-owned PID、recorded PGID 成员或产品/SDK/producer literal 路径进程；这不是即时或持续资源清零证明。

每例 RF3 证据为三 Data 新增路径集合差与 raw SHA-256 内容相关校验（2000 个新路径/副本），并有 SDK 对全部 1000 文件完整读回。原 PUT receipt 检查保持，但没有每次成功 API 与对象/receipt 的独立 transcript，不能扩成逐 ACK 持久性、跨物理机、掉电或阵列在线重建资格。

| 本轮累计计数（非字节） | 数量 |
| --- | ---: |
| logical Authority entries | 10,910 |
| SDK actions（含 warm/fullread/sample） | 4,160 |
| namespace regular files | 2,128 |
| backend physical object paths | 12,768 |
| span records | 38,000 |
| 合计 | **67,966** |

最终执行前的 plan-v3 明确 70,000 operations + 30,000 files + 200,000 spans = 300,000 上限，绝对用户上限 1,000,000；实际未超预算。原 plan-v1/v2 和 v1 FAIL 保留。两例 instrumented 观察值 c1/c8 为 113.648203/156.151769 ops/s，仅用于本次诊断，不能与历史速率相除宣称提速。

## 关键留存与本步门禁

完整路径均位于 D，完整 SHA 存原 JSON；下表 SHA 为前 16 位。

| 产物 | SHA-256 前缀 |
| --- | --- |
| [plan-v3.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/plan-v3.json) | `0026ef0d940ee6c7…` |
| [sdk-final-binding-v1.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/sdk-final-binding-v1.json) | `5ac2c3147214fee8…` |
| [runtime-admission-v2.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/runtime-admission-v2.json) | `d86b540ec3f949d0…` |
| [diagnostic-terminal-v1.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/diagnostic-terminal-v1.json) | `66f23db43d87672b…` |
| [diagnostic-terminal-v2.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/diagnostic-terminal-v2.json) | `a88a0acb42c7d0b0…` |
| [diagnostic-results-v2.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/diagnostic-results-v2.json) | `0e0d427e0c25d575…` |
| [span-analysis-v2.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/span-analysis-v2.json) | `e9496851ce172df8…` |
| [phase-analysis-review-v2.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/phase-analysis-review-v2.json) | `1eb00646e7579850…` |
| [runtime-independent-review-v2.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/runtime-independent-review-v2.json) | `59170331cd3ae6ef…` |

本步只提交报告与维护文档。root 已在主树完成下列六项检查，全部实际退出 0；Go/module 1419 输入 canonical SHA `c27542c5b9479b85ed322b3c558ecd9dbe18a8f430a05bb13a6303062ae106c9` 前后不变。GOWORK=off/GOMAXPROCS=4、CGO0（race 为 CGO1），TMPDIR/cache 均为上述 disk4 路径。

| 主树检查 | 实际 wall 秒 | 退出码 |
| --- | ---: | ---: |
| gofmt -l（源码枚举，无未格式化输出） | 0.409615876 | 0 |
| go test ./fs/cluster ./fs/cluster/files ./fs/cluster/data | 20.054790050 | 0 |
| go test ./... | 64.826440035 | 0 |
| go test -race ./fs/cluster ./fs/cluster/files ./fs/cluster/data | 54.858915660 | 0 |
| go vet ./... | 0.518457611 | 0 |
| go build -trimpath -o bin/compactfs . | 1.400895246 | 0 |

实际 `bin/compactfs` SHA 为 `4fef5c59421b7208fd8bf4ead3e0065254f02b8e6f49e37b0c971c161d64bc37`，本步未运行该主树 ELF。命令/env/log SHA 留于 [root-qa-v1/results.json](/srv/compactfs-xfs/disk4/cpfs-writepath-span-20261129.3k0cl1ts/root-qa-v1/results.json)（文件 SHA 前缀 `57794457d8cc5401…`）；这组主树检查与私有 SDK 既有测试、dc22056 产品的两个诊断 case 各自绑定，不追授当前 HEAD 的 E2E/性能资格。

当前正式性能目标、当前 HEAD 的百万复验、HashiCorp 生产迁移/WAL-native conversion/operator fence、在线重建写、跨物理机与物理掉电仍 OPEN；其他 worktree 的候选未采纳，不属于本报告的实现或收益。
