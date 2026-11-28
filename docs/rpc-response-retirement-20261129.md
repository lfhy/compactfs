# RPC 终端响应与 inflight 退休顺序修复（2026-11-29）

本步修复真实控制 RPC 的完成顺序：终端响应写到连接前，先移除该请求的 active 记录。此前独立 writer 可先发出响应，客户端收到成功后串行发起下一请求，服务器却仍计入上一请求，`MaxInflight=1` 时错误返回 `resource_exhausted`。新实现保留真正执行中的限流、有限响应队列和取消/关闭所有权。

定向证据已完成：旧 observer-only overlay 的 normal/race 各两项真实断言失败、一项限流正控通过；修复后三例各重复 50 次，normal/race 各 150 PASS；原 Eventual Meta 集成测试各重复 20 次，normal/race 各 60 个 Test PASS events。独立 focused 审计 47 检查、36 引用通过。完整 17 QA 已 terminal、各 exit0，源码冻结前后相同；其独立 QA 审核 52 检查、61 引用通过，提交号尚未产生；本报告不声明已合入主树。

范围仅限同宿主 Linux 真实认证 WebSocket、Eventual Meta/RF3 集成与本步后续明确完成的网络门禁。无新公开 API、wire/卷格式、共识或持久确认语义，没有文件吞吐 A/B。20.5397 倍历史单 Writer 写差距、正式当前/百万复验、迁移/operator fence、在线重建、跨物理机及掉电仍 OPEN。

## 触发与因果边界

先前 Acquire 候选撤回后的独立恢复树，1416 输入 canonical `acdf6ff85dac1149f37ff8f2a95ea4e4870deec1743aacd0b9240201340614bb`，完整测试真实失败：`TestEventualMetaRuntimeOfflinePeerCatchupAndRestart/native` 在目标序号 17 时 peer Ack 为 15，并记录 `resource_exhausted: RPC inflight limit reached`。原件保留于：

`/srv/compactfs-xfs/disk4/cpfs-acquire-borrow-screen-20261129.kzbzi0tr/restored-qa-v1/full.log`

SHA256 为 `94ea5100aea054c38bea250b7feb2a0df22708b98bf6c4622e9d711b4dbb1368`。其内部 enqueue/defer/writer 调度没有直接跟踪；以下源码链条解释可达性，本步确定性交错负控才直接暴露该完成边界，不能反推原 full 失败的精确调度。

旧 [RPC 实现](../fs/cluster/rpc.go)在 handler 返回、构造终端 response 后仅将其送进 `out`，`stop/delete(active)` 留在 handler defer。独立 `runWriter` 可先完成网络发送；client readLoop 随即交付 reply，`Call` 返回并释放本地 slot。下一串行 Call 已合法开始，服务器 active 却可能仍含旧请求。map 锁没有数据竞争，但不能建立退休先于响应可见的顺序。

[EventualSender](../fs/replica/eventual_rpc.go)每 peer 串行交付，客户端与 replica 服务器均配置 `MaxInflight=1`；每轮就有 status→apply 的连续调用。`callWithTimeout` 先 reset 失败连接，`permanentEventualError` 又将 `CodeResourceExhausted` 判为永久，Run 退出，home owner 只记录错误而不自动重启，因而可永久停在旧 ACK。该错误 code 也用于确定性的消息超界；本步修服务器交接，不修改 sender 的分类或用自动重试掩盖错误。

## 资源与完成所有权

[修复](../fs/cluster/rpc.go)给私有 `rpcOutbound` 加 `beforeWrite`，由服务器响应携带 retire 闭包；未新增 wire 字段。handler 的本地 `queued` 不跨 goroutine 读写，所有权只有一位：

| 状态 | 退休与收口责任 |
| --- | --- |
| handler 执行、序列化或等待有界 out 容量 | active 仍保留；未持 activeMu 等队列或网络 |
| ctx 取消导致未成功入队 | handler defer 执行 retire |
| response 已成功入队 | writer 独占 retire；handler defer 不再删除 active |
| writer 通过签名/长度检查、准备 writeFrame | 同步 stop/delete 完成后才发帧 |
| 入队后 writer 因 ctx/长度/连接失败退出，未发帧 | 原连接 defer cancel、stop 所有 active、等待 handlers/writer；连接 map 随该生命周期释放 |

入队成功后旧 handler 即使延迟退出，也不会误删已复用同 request ID 的新 active。队列阻塞时不提前释放 inflight，避免慢接收者不断制造已完成但等待入队的 goroutine/payload。取消帧仍只取消原 context，未结束的 handler 继续占预算；本地取消先返回并不证明远端完成或回滚。

原身份/MAC/sequence/deadline/长度检查、真正执行中的容量限制和 RPCServer.Close join 契约保持。handler 仍须响应 context；取消不能撤回已经 durable 的业务操作。quorum、native Sync、Apply、Lease/Fencing、RF3 与上层幂等 ACK 均走原路径。

## 确定性夹具和旧负控

新增 [255 行测试](../fs/cluster/rpc_response_retirement_test.go)使用真实已认证 WebSocket、服务器 MaxInflight/WriteQueue 各 1；客户端允许多个 slot，以便单独验证真正重叠时的服务端预算。两个未导出 observer 仅在 Serve 前安装，生产为 nil：

| 测试 | 受控交错与断言 |
| --- | --- |
| `TestRPCReplyVisibleRetiresInflightBeforeHandlerExit` | 首次 Call 真正收到 response 后，旧 handler 仍冻结在入队后；第二串行 Call 必须成功，不能依赖旧 handler 退出 |
| `TestRPCReusedIDLateHandlerCannotRetireNewCall` | 首次 Call 已删 client pending，复用 ID1、wire sequence 继续递增；第二 handler 执行中放行旧 cleanup，再用 over-limit probe 证明新 active 未被误删 |
| `TestRPCExecutingHandlerStillConsumesInflight` | 真实 handler 执行中必须拒绝第二请求，完成后连接仍可继续使用 |

LIFO cleanup 先释放测试 gate、cancel 并 join 自有 caller，再关闭 client/server/HTTP；通道容量与发送次数匹配。这些三例没有直接覆盖每种满队列、size-failure 调度，不能扩称所有错误路径的运行证明；现有取消/关闭/超界测试与完整 QA 另行绑定。

旧 overlay 基于父提交 `bf2b2d62b44e8d30c899609c327d1fb5972fd2b4` 的原 rpc.go，只加两 observer 字段、原入队后/原退休后调用及格式调整，没有 `queued`、`beforeWrite` 或修复。独立审计逆转精确 observer/格式片段后与 bf2 原对象核对。旧 normal/race 都实际进入三个测试：第一在 line105 返回 inflight 错误而失败，第二在 line180 未进入复用 ID 的第二 handler 而失败，第三真正执行中的预算正控 PASS。不是编译错误负控，也没有放宽阈值或选择重跑样本。

## 冻结与定向运行证据

本步独立 artifact：

`/srv/compactfs-xfs/disk4/cpfs-rpc-response-retire-20261129.vnn16t0k`

其 checkout parent 为 bf2，唯一生产修改为 `fs/cluster/rpc.go`，另新增上述测试；Go/module 共 1416 输入，canonical SHA256：

`465bc754f7cd51846fa7e9964eaf01f5eb6cca496295d6525196e480a6d79e8d`

rpc.go SHA256 为 `e8ab9ffe9fdd77eeb1214f369a5f4f5d29ea2475bae7ea45f891126dab717180`；新测试为 `a44ed55ca77e7a7749d96db2aa517c396f375a823d467324a0f54ad889a88ee3`。旧原 rpc.go 为 `31aecfd9ac9693d16468b1777c8cf4c2fd94f5b64e6b9ac469a7b8dec785427f`，observer-only overlay 为 `d95df4cd2710472eff708f22324f4a2a07b54c0682c830f3b74754c80fb96eae`。

环境为 Go1.26.0、GOWORK=off、GOMAXPROCS=4；normal CGO_ENABLED=0，race 为 1；TMPDIR 使用 disk4/tv32，共享 disk4 Go cache。数据和原始日志留在该独立 artifact，未写 `/data1`，未重建旧性能 baseline 或重测性能。

| 定向运行 | normal | race |
| --- | --- | --- |
| old observer-only，三例各1次 | 2 assertion FAIL + 1 PASS，exit1 | 2 assertion FAIL + 1 PASS，exit1 |
| fixed，三例各50次 | 150 PASS，exit0，wall0.114810249s | 150 PASS，exit0，wall1.408612854s |
| 原 Eventual 集成20次 | 60 Test PASS events，exit0，wall16.181987241s | 60 Test PASS events，exit0，wall27.485849822s |

集成每次包含 parent、native、bbolt 三个 Test PASS events；每模式为 20 次完整父 case，不称 60 次独立全矩阵。独立审计先逐 Test 拼接 Go JSON Output 碎片，再核对事件、真实 RUN/PASS 和无 fail/skip；旧/新三例日志为直接 ELF 输出的文本，保留真实断言位置。

四份 actual test ELF 均实际构建并留存；Python 独立解析 ELF `.go.buildinfo`，normal/race 的 CGO/race 设置正确，四份均没有 vcs/vcs.* 字段。source 绑定来自实际构建 argv/env、冻结清单及原件 SHA，不补造 VCS stamp 或连续 kernel exec 签证。

| 测试 ELF | SHA256 |
| --- | --- |
| old-normal-rpc.test | `f9978037fd5d5d6ba0d2d03c8c001009509fb6d1043e8dca75b1855eeba7a5d8` |
| old-race-rpc.test | `9cab5018cab7073f6c879996d8f49bb2918f4233b04cfa30caaa5af27f2d39ce` |
| fixed-normal-rpc.test | `455779ac790892cb71c794d1b47375136b1ae30a1eed73fe9e1047acf40dd071` |
| fixed-race-rpc.test | `3861857db0d3f9214d00891a464c6117334a2bb3c7d25f87048766db9113b7b9` |

`focused.py`、`focused-source-v1.json`、`focused-commands-v1.json`、`focused-ELFs-v1.json`、`focused-completion-v1.json`、old observer origin/overlay 与全部日志保留。独立 `independent-focused-audit-v3.json` 为 47/47 检查、36 引用，SHA256 `7d1dfac9b54fd3e3a49cab651f1d39abd2694dc18fa06ccb95cd2ca6e076c3f8`；同名 Python 脚本只读原件，不运行 Go/ELF。

审计历史也保留：v1 在去除 Go module buildinfo 的二进制 framing 前错误执行 UTF-8 decode；v2 的唯一比较失败是展开 defer 使用 Go 自动分号，而原对象为显式分号。v3 先按字节去 framing，并逆转该精确已知 defer 格式后比较。修正只涉及审计器，未修改产品、源冻结、原日志或重跑 Go。

## 完整 QA 与后续边界

本步独立 qa.py 的 17 个唯一 gate 均已 terminal exit0，逐行 source-before/source-after 均为上述 1416/465bc754…，`sources_stable=true`；两个完整清单同为 `f912963d7aa4ffd01616e38178bd206a742256e6ff751d6e4aa8f14e8250e042`。原始 `qa-v1/results.json` 保存每项完整 argv/env、日志 SHA 与耗时；以下 wall 为外层实际命令时间，不将其相加解释为服务请求延迟。

| gate | CGO_ENABLED | wall seconds | exit |
| --- | --- | --- | --- |
| gofmt | 0 | 0.036459617 | 0 |
| affected | 0 | 55.180317823 | 0 |
| full | 0 | 75.269767484 | 0 |
| race | 1 | 94.943189190 | 0 |
| vet | 0 | 2.680831585 | 0 |
| build | 0 | 4.073728497 | 0 |
| race-build | 1 | 8.319389361 | 0 |
| meta-weighted-netns-normal | 0 | 22.606582909 | 0 |
| auth-normal-build | 0 | 1.279365106 | 0 |
| auth-weighted-netns-normal | 0 | 2.882686437 | 0 |
| meta-hashicorp-netns-normal | 0 | 16.119420931 | 0 |
| auth-hashicorp-netns-normal | 0 | 5.603891580 | 0 |
| meta-weighted-netns-race | 1 | 31.286170322 | 0 |
| auth-race-build | 1 | 2.324214865 | 0 |
| auth-weighted-netns-race | 1 | 4.198516405 | 0 |
| meta-hashicorp-netns-race | 1 | 26.696917130 | 0 |
| auth-hashicorp-netns-race | 1 | 7.063247484 | 0 |

17 项 wall 合计 360.564696726s。共有环境为 `GOWORK=off`、`GOMAXPROCS=4`、`TMPDIR=/srv/compactfs-xfs/disk4/tv32`、`GOCACHE=/srv/compactfs-xfs/disk4/cpfs-weighted-entry-decode-20261128.ty3_7lpa/go-cache`。affected/race 精确覆盖 cluster 父包、authority、writerlease、files、replica、utils/raft、utils/hashicorpraft、cluster/auth、cmd/auth、cmd/server 十包；full 为 `go test -count=1 ./...`，vet 为 `go vet ./...`，产品 normal/race 构建均带 `-trimpath`。

八项 netns gate 的开关、work root、KEEP 与 Meta restart binary 由各 row 的实际环境绑定；normal 使用 normal 产品/Auth helper，race 使用实际 race 产品/Auth helper。Auth helper 是留存 `go test -c` ELF 中运行的真实服务，不能称为 compactfs CLI。测试通过只限同宿主 Linux；八项均有显式 RUN/PASS、无 SKIP，启动代码及实际保留配置/spec 已绑定；Meta HashiCorp 的实际测试显式注入 HashiCorp engine 与 mTLS 参数，不能只据默认 credential engine 字段作结论。

`binary-binding.json` 留存四份 QA ELF 及 buildinfo：

| QA ELF | SHA256 |
| --- | --- |
| compactfs-normal | `b3547e39aff5cbdeec70ce4e4e7227d5c9b32f2216c98467dec69a5e8c90a5ff` |
| compactfs-race | `7034a0e9183d552df1ebf2efb3d0707cb88b694e2608e68a2ca293174cb5db08` |
| auth-test-normal | `f247c32d3eaf5416e9050d8637e57afcf22d1500e787a04ef546c108d766e54c` |
| auth-test-race | `5d1f7ed05671e482503d90339b6ce096d219036c081035b26e4aba33f4a09784` |

实际 ELF 与记录一致，buildinfo 均为 Go1.26.0、linux/amd64、compiler gc、buildmode exe；normal CGO0，race CGO1 且 `-race=true`，Meta 产品均 `-trimpath=true`。四份实际 ELF 都没有 vcs/vcs.* 字段，不将 parent bf2 写成 ELF 内含的 VCS 签章。独立 QA 审计已逐字节核 SHA，并通过 readelf 读取实际 `.go.buildinfo` 与记录核对，未执行 Go 或产品 ELF。

`independent-qa-audit-v1.json` 为 52/52 检查、61 引用，SHA256 `f3a0fbe9e27691ea552a9c86464c6bf1beb7e671b7f72a7c528e9caf8deb41d9`。与 focused 的 47/36 审核各保范围；本报告收口前又逐引用复核 QA 的 61 份原件 SHA/size 全部一致。源码、四实际 ELF、17 argv/env/log 与八个明确网络 PASS 已绑定，不是历史 kernel exec 的连续签证。

网络资源保留三个离散切点：原 `network-before.json` 为 7 links，原 after 为 13，比 before 多 `cfspvh025861`、`cfspvh025862`、`cfahv034490`、`cfspvh053191`、`cfspvh053192`、`cfahv076081` 六个 host veth；两个原切点 named netns 都为空。独立审计在 UTC `2026-11-28T17:10:29.171523+00:00` 的 later cut 观察到 link 名称集合回到原 7，named netns、记录 owned host links、四份 QA ELF 的精确可执行路径进程及原数字 Meta PID 观察均为 0。原 after 不能改写为即时清理成功；later 只证明该次观察，不证明同步/连续清理或解释变化原因，数字 PID 也不能替代历史进程身份。审计仅观察，未清理资源。

主 Acquire 借用规划候选已判 NOT_ADOPTED、生产规划已恢复原 scalar clone；其原 screen 最终 FAIL、原 acdf 恢复树 full FAIL 与所有 raw 均保持，不能借本步 RPC QA 改成原性能或原恢复 PASS。RPC 独立提交/合入后，保留的 Acquire 测试与性能拒绝报告仍须在新来源上完成自己的恢复绑定和验证，分别提交。

本步只闭合控制 RPC 的完成交接窗口。后续性能工作继续定位实际同步事务路径，保留原门槛、矩阵、Sync/quorum/RF3 和失败记录；不复活已拒 R/U 候选、降低同步边界或把组件收益换算为端到端提速。
