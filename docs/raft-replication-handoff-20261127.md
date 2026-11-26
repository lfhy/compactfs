# Weighted Raft 复制 worker 的 queued-kick 交接修复（2026-11-27）

本步修复已确定复现的即时复制唤醒丢失；根全量门禁与四个真实产品 case 已通过，三对成本诊断观察c1 +1.359%、c8 −3.313%；修复保留，c8成本继续OPEN，不作整体或稳定提速结论。

`replicatePeer` 曾在锁内决定 `more=false` 后先解锁，随后才由 defer 清除 `inflight`。其间的新 broadcast 看到 peer 仍 busy 而跳过，旧 worker 随后退出，丢掉该次 kick。
生产原路径仍可被下一 heartbeat 或其他复制通知唤醒；本报告不把它描述为永久不可用，也未证明它是当前吞吐主瓶颈。

修复只在每个固定 peer 的本机调度状态中增加一位有界 `wanted`：busy 时合并通知；worker 持 `Node.mu` 捕获最新 tail/pending/commit cut 时消费；退出时先归还旧 owner，再按当前角色、term、可用性仅交给同一 peer 的一个 successor。
退出不发送全局 wake 或 changed signal，错误不会在无新 kick 时自行重试；Close/fatal 不接班。单 peer 普通复制 owner、exact ACK、quorum、Sync、pending 与本机 Apply 确认边界保持。

源码入口为 `utils/raft/protocol.go:420` 的 broadcast、`:439` 的 owner 启动、`:448` 的退出交接和 `:474` 的 cut 消费；状态归 `utils/raft/types.go:203`。
两份 production Go、新增一份 420 行 `replication_handoff_test.go` 和叶指南构成本步范围，658 份原测试逐字不改；没有新公开接口、wire/卷格式/schema 变化。
两个包内 hook `beforeReplicationRelease` / `afterReplicationBroadcast` 生产均为 nil，测试时锁外运行并响应生命周期取消；nil 退出路径保留原来的一轮状态锁。

冻结的私有源码基于 `e4bfb8b3c600cd6b2a26cdb7145c7706dfb871f4`；根门禁基于仅文档变化的 `cff3269a5325c773f29b1a63af9e60c3d1704175`。
1379 份 Go/module 输入 map 为 `0b01658876b20947c2645230d61e0822e10b7901741a07d9f0d3a806e01b69d8`；生产补丁 SHA 为 `8ba5e1fc351472020b2c072b74cc01a547ed10973bba25055bb65d9ad4b3c1dd`。
逐文件 SHA、完整补丁及独立 review 见配套[机器摘要](raft-replication-handoff-20261127.json)的直接证据引用；源码冻结后没有为通过测试修改主回归断言。

旧逻辑加两个 nil 调度 hook 的负对照保留原件，实际 HTTP/bbolt fixture 在旧 worker 退出窗口发新 proposal，再停驻真实 run/ticker，排除后续 heartbeat 救活。
它于 2 秒结果期限精确失败于 `lost replication kick`（package 2.262s、wrapper 4.005931s、exit 1）；这不是编译失败，期限不是性能指标。
修后相同主回归成功，并检查真正远端 WAL、下一 index 与本机 test-RAM Apply。

| 定向最终验证 | package 秒 | wrapper 秒 | exit |
| --- | ---: | ---: | ---: |
| normal，四个新回归及相关 pending/term/read-quorum | 8.585 | 8.909968 | 0 |
| 同组 race | 10.295 | 13.215353 | 0 |

两次最终运行输入前后相同。新增边界包括 idle append 的错误/坏 MatchIndex 后有限交接、真实 higher-term Handle、Close 取消/join，以及取消 pending 先落未提交尾部、后续新 index 提交两条命令。
独立只读复审无 blocker，并核对 658 旧测试与负对照主函数体逐字保留；原负对照日志和前期结果均未覆盖。

| 根门禁 | wrapper 秒 | 结果 |
| --- | ---: | --- |
| affected：raft/Authority/replica/cmd-server | 47.332108 | exit 0 |
| `go test ./...`，54 包 ok / 42 cached | 44.695940 | exit 0 |
| 9 个相关包 race，`-count=1` | 61.379043 | exit 0 |
| `go vet ./...` | 1.215967 | exit 0 |
| `go build -trimpath -o bin/compactfs .` | 3.541614 | exit 0 |

根门禁全部保持同一 1379 输入；根 ELF 为 `7fcdd463111a29b1428887f1dd3d4103b841b9b2689cf1356c16c3a610e2a407`。

真实产品已完成 pure/race build（1.176318/7.834743s），weighted 普通/实际 race（13.113317/38.890189s）及 Hashi 普通/实际 race（16.650469/26.917862s），均 exit 0、source unchanged；四 case cleanup 均通过。
产品使用既有真实多进程 weighted snapshot/TCP-relay 与 Hashi kernel-netns 门禁；最终只读审计首执通过，14个直接引用及每侧6端口/owned/网络清理见配套JSON中的产品manifest（SHA `640b625a23bd415cd0ad84ad54e28523f1c2c760e5b3bfb7bae65dbb638a72c3`）。
产品 pure/race ELF 分别为 `4c6bd42e5578f38f2672c7ce387a521d322870d283c7725993427ce73b88ad4a` / `4818ea98e232e4d6396705eb5507cbebcb9b6b98eab157eb2a6be1f35872df86`，不声称与根 ELF 相同。

三对成本诊断使用base cff及相同三Meta等权/priority100/80/60、1Auth/3RF3 Data/1Gateway，GOMAXPROCS2/GOGC200，缓存及用户负载保留。每case各400次c1/c8、256B raw、1MiB最大chunk、backend逐Sync(true)。

| 对次 | base c1 | 修后 c1 | base c8 | 修后 c8 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 108.421 | 106.580 | 135.052 | 128.307 |
| 2 | 105.151 | 107.530 | 137.937 | 132.280 |
| 3 | 104.657 | 103.816 | 130.125 | 130.578 |
| 各侧中位 | 105.151 | 106.580 | 135.052 | 130.578 |

单位ops/s，分母为实际worker最早开始至最晚结束区间；整case耗时不是吞吐分母。各侧中位之比为+1.359%/−3.313%，配对变化中位为−0.804%/−4.101%；三样本无CI，不据此称稳定收益或稳定回退。c8成本真实保留，未证明额外空Append是其原因。
六case均exit0、12guards通过、4800 measured写0失败；156完整采样读回、最终28800 RF3实体文件路径/字节核对。首且唯一原审计PASS：1560checks/940refs；保留原false dataset coverage/receipt关联标志，不升级逐ACK证明。
候选ELF逐字等已过产品门禁的pure ELF，before/after源与ELF不变；本步为已复现的liveness缺陷修复，预先声明无性能采纳screen，未改阈值或补跑样本。
首次prepare因冻结intent路径拼错失败，当时0build/0timed/0audit，原FAIL保留；v2仅修一行路径后才开始唯一两variant构建及六case。原审计器字节不变，其format/末条limitations的placement/namespace旧措辞保留，本H范围以两生产patch/plan/source为准。QA兼容sidecar沿用race8名称，实际原生命令为9包race，包含utils/raft。

独立 pre-H CPU 诊断仅作背景：原 SDK c1 8000 次 256B 写 0 失败、全 8000 读回，Meta1/Data1 两份 20s profile 严格位于真实写区间。
该旧输入为 1378 份、map `f3557fe87076af174061264cb764538a5b4c9bb2c716b7b7b4c96f7787ab2b7e`；采样 CPU 总计 Meta1 12.33s、Data1 1.20s。CPU 不含睡眠/I/O 等待，累积调用栈重叠，不能归因全部 wall 或证明本修复提速。

测试使用 `GOWORK=off`，normal `CGO_ENABLED=0`、race 为 1，短 TMPDIR 为 `/srv/compactfs-xfs/disk4/t.PwcyZy`；运行数据只在 disk4 隔离目录，不写 `/data1`。
局部真实三 Node HTTP/bbolt 使用 RAM test Apply，须与产品 native/RF3 门禁区分；不是跨物理机、掉电或正式性能资格。
故障静止回归停驻实际 run、使用 idle append，未动态组合“新 pending 达 quorum + 另一 peer 故障 + 活跃周期 run”；无全局/changed 退出通知由源码复审支持。
Higher-term 测试是实际 handler 边界，不是旧 owner 停驻期间的完整重选；read/vote RPC 不属于普通 peer replication owner。
百万、正式旧新对比、全局门禁剩余项、RAID 在线故障/重建写入、跨机与物理掉电等既有 OPEN 项不因此闭合。
