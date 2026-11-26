# External mapping 后一次 quorum 复用（2026-11-27）

本步在同一 external commit RPC 的 mapping Update 与原有 Sync 之间，允许复用成功 weighted proposal 的 quorum/Apply 线性化点，最多省一次重复读 quorum。真实 native Sync、错误传播、proposal quorum、RF3、lease/fencing 均保留。实现和完整门禁已通过；**没有证明整体吞吐改善**，主要性能差距仍未闭合。

源码基线为 `5027580ee2857aa39f9650410de9fb7e79e4893f`，七个生产 Go 文件补丁 SHA-256 为 `d968d64bc8269440589616b58ac1aa8b1b1a22cdd8f693fd8de4c35894f77008`。完整数据与逐项证据见 [JSON](postcommit-quorum-proof-20261127.json)。

## 实现与边界

- [Authority proof](../fs/cluster/authority/post_commit_proof.go) 提供本地可选 `TransactWithPostCommitProof`、`ViewAfterCommit`、`PostCommitProof.Revoke`。旧 `Transact`、`Result` 和 wire/卷/事件格式不变。proof 不进入 session、后台队列或持久化状态。
- [meta capability](../fs/meta/post_commit_sync.go) 的 `BeginPostCommitSync` 经 [Scope](../fs/meta/scope.go)、[replica Engine](../fs/replica/post_commit_sync.go) 接到 [core external mapping](../fs/core/external.go)。Scope 保留前缀、CommitAdmission 和 borrowed lifecycle，只有 base 显式支持才暴露能力。
- proof 只来自真实 proposal 成功及 local Apply，绑定 Authority/runtime、app/完整 Raft cut、term/activation、epoch/incarnation、domain watermark、snapshot/config，并要求没有 pending/tail。只有一个消费者；复制 wrapper 共享消费和撤销状态。
- 完整 cut 不符走原 fresh `ViewBarrier`；已知 inactive/fenced/closed 拒绝。相同 Status 本身不能证明远端没有其他 leader，正确性依赖**同一高层操作中先前成功的 quorum proposal**。这不是本地锁、TTL 或 leader lease 替代共识。
- core 立即 `defer finish()`；额外 Update、嵌套、不同 Engine、取消、失败、重复消费或 finish 均使复用失效。撤销在 Authority gate/apply lock 内重验，覆盖 Sync 已取走 proof 后等待 gate 的竞态。Revoke 不取消或等待已准入的 native Sync；低层受信调用方必须在实际操作结束时撤销，Background context 不会自动表示操作已结束。
- 只覆盖**无自动 History**的 external mapping 路径。History 保留完整四次读 quorum、六次 native Sync。HashiCorp、paired、不支持能力的引擎和普通 Update/Sync 保留原路径。

生产链为 Meta `replica.NewEngine` → namespace `meta.Scope` → storage Profile → `core.CommitExternal`。共同 core 调用方可达；普通 FUSE/Afero/NBD 写入不新增 scope，也不增加 CLI/TOML、默认配置或依赖。布局/codec/RF3 receipt 没有变化，本步未新增八种 RAID/EC 在线故障中写入的资格。

新建 256B raw/fixed 稳态源路径约六次 Files RPC、九次读 quorum、五条应用 proposal（包括未合批的异步 release；实际 cleanup 可合批）；这是源码计数，排除初始化、续租、重试和目录创建。符合 exact-cut 条件时九次读 quorum 最多降为八次，**未测生产 fast-path 命中率**，也不能把源码计数当运行时延迟归因。

## 失败边界与测试

原第三次 native Sync（pre-drain、mapping Apply、post-publication）保留：第三次失败返回原错误；已发布 mapping 不回滚；新的 dirty generation 不继承旧 durable 标记；重试重新验证并读回完整正文。[原测试](../fs/replica/external_commit_boundary_test.go) 整个文件保持原 SHA `ea9cd2821b0d737c33b2716eae835432a8310d781288e9fe0a457089fcf5b0f8`，没有删改旧测试。

定向测试共 27 个顶层目标（20 新、7 旧），覆盖一次消费、真实 native Sync、取消/错误/其他命令、同 term 未决 tail、Close/Open、Hashi/paired 回退、并发 Apply、gate 等待时撤销、第三 Sync 故障和 History。Authority fixture 为两个实际 voter、replica fixture 为三个，均经本机 authenticated TCP/WebSocket；不是跨物理机。

最初 focused-normal-1 因 fixture 名字冲突及 higher-term fixture 缺 voting/apply 水位失败，修复 fixture 后通过。normal-3 发现 History 实际有六次 native Sync；随后完整排除 History，不省内部 RecordHistory Sync。原始失败均保留。最终定向普通 11.355s、race 44.111s；两个隔离精确负控分别使“省一次真实读 quorum”和“finish 撤销已取 proof”断言失败，恢复后通过。

恢复到含独立 Hashi lifecycle 修复的 `5027580` 后，root 的 1,368 个递归 Go/module 输入和产品测试完全相同，718 个为生产输入。canonical 计数 1,366/716 只排除两份 nested-module 文件；A/B candidate 少三个新增 proof 测试，生产输入仍完全相同。

| 提交前门禁 | 结果 | wall 秒 |
| --- | --- | ---: |
| authority/replica/meta/core `-count=1` | PASS | 45.758 |
| `CGO_ENABLED=0 GOWORK=off go test ./...` | PASS，54 包，43 cached | 46.762 |
| 七个相关包 `CGO_ENABLED=1 GOWORK=off go test -race … -count=1` | PASS | 62.670 |
| `CGO_ENABLED=0 GOWORK=off go vet ./...` | PASS | 1.233 |
| `CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .` | PASS | 3.405 |

实际产品测试使用三 Meta/三 RF3 Data；weighted snapshot/install/restart 与 TCP relay 隔离普通 13.773s、实际 race 产品+harness 38.644s；Hashi kernel netns/veth 普通 20.796s、实际 race 产品+harness 29.824s，均 PASS 而非 SKIP，owned process/port/netns/veth 清理通过。411 项产品 artifact 由根再次逐字节校验。它们覆盖既有恢复/隔离/强杀场景，不增加本功能专用掉电故障点证明。

早期 product-v1 Hashi race 的 `file.sync EOF` 失败发生于 paused-writer baseline setup 的 Sync 阶段，尚未进入后续暂停/隔离场景，完整保留。之后先独立提交 [dispatch 生命周期修复](hashicorp-dispatch-readiness-20261126.md)，再将本步 root、产品和 A/B 双方重绑该基线；原 EOF 未被唯一归因，不能用后续通过抹去它。

## 真实 A/B

预声明 `base1 → candidate1 → base2 → candidate2`；每 case 新建三 Meta（weight 1/1/1、priority 100/80/60）、三 RF3 Data、单 voter Auth（1/100）和 Gateway。每 case 依次 400×c1、400×c8，256B raw/fixed 1MiB，每次 `CreateData+WriteAt+Sync(true)+Close`，全程保留 Sync/quorum/RF3。`GOMAXPROCS=2`、`GOGC=200`，缓存不清，现有用户负载保留，计时窗口无其他本任务 Go build/test。数据全部在 disk4 隔离根。

| variant | c1 ops/s | c8 ops/s |
| --- | ---: | ---: |
| base1 | 105.416 | 126.758 |
| candidate1 | 101.842 | 132.213 |
| base2 | 102.891 | 123.459 |
| candidate2 | 102.605 | 127.463 |
| base 中位数 | 104.1535 | 125.1085 |
| candidate 中位数 | 102.2235 | 129.8380 |
| 观察变化 | **−1.85%** | **+3.78%** |

只有两个样本/variant，不能宣称稳定或整体收益，不能叠加其他提交的百分比。速率分母是实际 worker 最早开始至最晚结束；非整个 case wall，也不从已四舍五入的 wall 反算精确速率。延迟分位是 histogram bucket 上界，逐样本 p50/p95/p99 在 JSON。

独立 auditor 首次执行通过 1,024 项、624 个绑定 artifact，无审计失败/修订；第二审查者重算八个计时 stage 的速率、中位数及计数。根逐字节重验全部 624 artifact：3,200 measured writes、0 failure，3,456 setup-only records，总 6,656，104 次完整正文采样读回。所有写的 checksum 与确定性 payload 重算一致，但不能称全部写均完整读回。

producer 每个 measured write stage 执行独立 RF3 新路径 set difference/SHA 校验，检查点保留计数与方法；auditor 再读最终每 case 三个 backend 各 1,600 文件，共 19,200 物理文件，路径与字节相同。历史 stage 的完整路径列表没有落盘，不能补称 per-ACK receipt 或全部 mapping coverage。四 case 的 32 个 PID/starttime/PGID 均已退出、32 个端口不监听、workdir 无 mount 引用。

八份 case 前后 guard 同时绑定 Go/module、server ELF/buildinfo、实际 imported producer Python、wrapper/coordinator/build script 和 plan。base ELF `5e5bfa1f57e9be9aac49018b764041eb07332e3326be5db3752553ed8d2316fc` 与独立 lifecycle 产品 ELF 完全相同；candidate ELF `d4a7b25147576778ca3a8d0efd8fcb4ec20aff8d7b84f8ce63a544e20cb8294e` 与本步普通产品完全相同。SDK 在相同 variant 内绑定，跨 variant 不要求 ELF 相同。

ab-v1 因产品失败停于准备阶段；ab-v2 preflight 发现 imported producer 未绑定，也停于准备阶段，均 **0 build、0 timed case**。v3 增强实际 producer guard，声明矩阵、顺序、工作量和 Sync 语义保持，没有为得到 PASS 改 workload。

## 证据、部署和余项

私有证据根 `/srv/compactfs-xfs/disk4/cpfs-postcommit-proof-20261126.0bhljis1`；凭据和原始身份日志不提交。`final-evidence-index.json` SHA `9f99d9d39cb39966d1c85e17316d8c77260a130607a01adb402474861d1e82c5` 绑定 39 份顶层证据及产品/AB manifest。A/B plan SHA `419949bec2c96ec6d48702d937ed94cd537d2a99a6071813f70278cbe9b80ca9`，audit SHA `131f5603cd7a5dc2757de6621c21e3ddd910b352fd76080a1dcd0ffb9fc959df`。

部署无需改配置或迁移卷，weighted Meta 更新后在 eligible RPC 内使用能力；Hashi 保持旧路径。回退二进制无需转换 proof 状态。未实际生产部署；不保证滚动维护期间所有其他生命周期项已经关闭。

继续用真实写入 CPU/alloc/I/O profile 定位剩余串行工作。正式当前 HEAD 旧/新比较、真正多 command group commit、global direct/session/generic/HTTP/background/dirty owner 门禁、完整 operator rollout/native drain、RAID/EC 在线故障中写、跨物理机和物理掉电仍开放。本机 loopback/netns、native Sync 故障和 SIGKILL 不替代外部物理验收；未停用户服务、未访问或清理 `/data1`。
