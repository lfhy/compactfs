# HashiCorp Meta 注册入口 sealed-cohort 筛选（2026-12-04）

固定两轮 A/B 达到预先声明的诊断采用门槛；独立 verifier 实际退出 0，结论为 `ELIGIBLE_FOR_MAIN_QA`。**主树五门禁已全部通过，本步局部优化完成；正式文件吞吐及整体迁移验收仍 OPEN。** [机器证据](meta-registration-cohort-20261204.json)保存原始数值与 SHA 引用。

基线为 `6139639fdd374b0d6c9db802beff47725fd1ec07`。仅在 HashiCorp Meta 的 `node.register` / `node.heartbeat` 路径，把同一轮开始前已入队的存活调用者交给原有有界 sealed-cohort worker，共享该轮新发起的 `Authority.LeaderBarrier`；后来者必须等待下一轮。没有 TTL、跨请求缓存或延后等待以凑批。原 quorum、FSM/native Apply+Sync、注册租期、取消、Lease/Fencing 与格式边界保留，weighted 仍直接调用原入口。

接线位于 [meta_raft.go](../cmd/server/meta_raft.go)，独立 Run 生命周期与 [meta_registration_gate.go](../cmd/server/meta_registration_gate.go) 负责在关闭 Authority 前取消并 join worker。没有新部署参数、公共 RPC/SDK 或格式；原 HashiCorp Meta 配置自动使用该入口。

## 固定矩阵与实测范围

顺序为第一轮 parent→candidate，第二轮 candidate→parent；每 run 的 C1/C3/C16 各 240 次测量 ACK、48 次预热 ACK。共 12 cells、2,880 次测量 ACK、576 次预热 ACK，合计 3,456 次，0 RPC 失败，远低于每独立矩阵 1,000,000 对象/操作上限。候选生产源码与 main 四文件归档逐字节相同；基线/候选分别冻结 1,683/1,684 个有效 Go/module 输入，共同测试源码相同，并留存两种实际测试 ELF、四次原始日志和结果。预热只保存计数；每个测量 ACK 保存完整已净化 reply 供独审重验。

这是同宿主、**一个测试进程内三个真实 MetaServer.Run/HashiCorp voter**、真实认证 RPC 的 bootstrap compute heartbeat 诊断：`RaftReady=true`、`Active=false`，没有 Data 进程或 Data ACK 消费者。使用合法 compute 角色，注册租期仍为 30s；没有自动心跳周期、改原 default5s 或把原产品 fixture 的 40ms 心跳当成本矩阵。本矩阵没有生成文件对象，不能推出 active Meta、RF3 文件路径或生产 5s 心跳收益。

预先固定门槛为每轮 C3/C16 candidate wall≤parent 的 0.90，C1≤1.15，且全部 RPC、身份/应用 cut、资源检查成功，然后仍须通过完整主树门禁。[原 policy](/srv/compactfs-xfs/disk2/cpfs-registration-cohort-20261204-jdwg_8un/ADOPTION-POLICY-v1.json)在首次 screen 前已冻结，SHA `05878c2cc312f8172a5dcdd5b16efdb913f0f78dfbbbeaa03322154b5431e96b`，未按结果改阈值或矩阵。

## 十二个实测 cells

wall 是 240 次测量 RPC 的 monotonic 总窗口；ops/s=240/wall。P50/P95 是单次客户端 RPC 延迟，以下统一用 ms。

| 轮次 | 源码 | C | wall ms | ops/s | P50 ms | P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | parent | 1 | 99.521079 | 2411.549 | 0.351406 | 0.731234 |
| 1 | parent | 3 | 73.644175 | 3258.914 | 0.811013 | 1.399984 |
| 1 | parent | 16 | 75.380832 | 3183.833 | 4.747756 | 5.744937 |
| 1 | candidate | 1 | 111.619391 | 2150.164 | 0.494685 | 0.634492 |
| 1 | candidate | 3 | 47.417939 | 5061.376 | 0.523203 | 0.914888 |
| 1 | candidate | 16 | 12.421547 | 19321.265 | 0.659353 | 1.572711 |
| 2 | candidate | 1 | 103.367081 | 2321.822 | 0.352591 | 0.737072 |
| 2 | candidate | 3 | 48.379714 | 4960.757 | 0.524424 | 0.968285 |
| 2 | candidate | 16 | 13.319883 | 18018.176 | 0.684210 | 2.167972 |
| 2 | parent | 1 | 112.846240 | 2126.788 | 0.404662 | 0.693123 |
| 2 | parent | 3 | 73.765345 | 3253.560 | 0.810827 | 1.369916 |
| 2 | parent | 16 | 86.542652 | 2773.199 | 5.697205 | 6.684929 |

逐轮 candidate/parent wall：C1 为 1.121565 / 0.915999，C3 为 0.643879 / 0.655860，C16 为 0.164784 / 0.153911。**第一轮 C1 wall 确实增加 12.156532%**，虽在事先允许的 +15% 内，也不能表述为全并发均提升。两轮 C3/C16 改善只授予上述窄范围诊断筛选结论，不扩展为文件吞吐或正式 old/current 资格。

## 持久日志与资源

所有 WAL `LogBarrier` 均原样计入，包括未激活 leader 每约 100ms 重试 activation 带来的后台 Barrier；没有估算剔除，也不把 Barrier 与单个 ACK 一一归因。每 run 三副本结果分别留存；下表的全量是**每个副本**观测到的留存日志数量，不把三个复制本相加当独立共识记录。timed 分桶依赖 `AppendedAt` 的同宿主 UTC，仅作时标诊断，不是共识 cut。

| run | 每副本全部 Barrier | timed C1 / C3 / C16 |
| --- | ---: | --- |
| round1-parent | 868 | 241 / 241 / 241 |
| round1-candidate | 578 | 241 / 161 / 30 |
| round2-candidate | 577 | 241 / 161 / 31 |
| round2-parent | 868 | 241 / 241 / 241 |

四次各成功 join 3 个 owned Meta Run，并各重绑 7 个 owned 端口；12 个停止后的 Raft DB 及各日志摘要均保存 SHA。独立 verifier 重验 62 个引用、全部测量 reply、同 leader/term/完整应用 cut、12 cells、门槛及资源；`Store.Observe` 摘要由冻结测试 ELF 生成，Python 独审没有直接解码 bbolt。

新独立测试用真实单 voter 持久 Barrier 验证 prequeued/late 分轮、native Apply/Sync 未完成前不续约、部分/全部取消及 committed prefix、worker 未 join 时 owner 不得关闭；其普通/race 分别实际退出 0。它与三 voter RPC screen 的范围分开，不声称新故障注入覆盖了多数派丢失。原 Meta/Auth 产品多进程、lease/failover/minority/cold-recovery 断言由主树门禁继续执行。

## 主树门禁与未完成项

所有普通命令使用 `CGO_ENABLED=0 GOWORK=off`；race 使用 `CGO_ENABLED=1 GOWORK=off`。整合四份 Go 源后共有 1,685 个 Go/module 输入，下表为实际执行结果，完整命令、日志、输入及 ELF 引用见机器记录。

| 门禁 | exit | 秒 |
| --- | --- | --- |
| 六个受影响包普通测试（含实际 Meta/Auth 产品 opt-in） | 0 | 99.185406 |
| 相同六包 race（含实际产品 opt-in） | 0 | 191.798692 |
| go test ./... | 0 | 34.905909 |
| go vet ./... | 0 | 1.062975 |
| go build -trimpath -o bin/compactfs . | 0 | 2.264086 |

独立资格审计复核四个真实产品变体26次子进程启动、按变体去重30次端口重绑、14份成员采集、12份原计划grant及72份history观察，未发现owned进程残留。原每次join/释放断言保留；这里的独立端口审计仅为声明端口去重后的后置检查。


whole-transition verified consumer、原 coordinator 的 activation 后 raw raft.db 读回冲突、完整 held/control 历史、fenced rollback、正式 old/current 文件性能、跨物理机与掉电资格仍 OPEN。完整 policy、源码清单、ELF/log/index、独审输入/输出和实际主树门禁均见[机器证据](meta-registration-cohort-20261204.json)；数据仅位于 disk2 隔离目录，没有写入或删除 `/data1`。

Linux screen 默认跳过。复现需显式设置 `CPFS_REGISTRATION_SCREEN=1`、`CPFS_REGISTRATION_SCREEN_ROOT`（新未存在的自有 disk2/disk4 目录）、`CPFS_REGISTRATION_SCREEN_RESULT`（已存在自有父目录下的新结果文件）和 `CPFS_REGISTRATION_SCREEN_VARIANT=parent|candidate`。原完整固定4run命令、Go/module/overlay字节绑定与归档流程以机器证据的 runner 为准；不得复用已有数据目录覆盖历史结果。生产不读取这些测试开关。
