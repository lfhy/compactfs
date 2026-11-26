# HashiCorp 同一 live plan 的 native admission 回归

隔离产品验证已完成；主树整合门禁见文末。2026-11-26，在固定产品提交 `5f82ad6ae7ca18ef4a9c35f4518aa8ed24d08d54` 上，测试保留原 RPC、session、handle 和已 publish 的 RAM plan，执行一次精确 expected-generation 的管理 Fence，再用原请求提交。普通与实际 race 产品均在旧 lease 过期前从 native admission 返回 `ESTALE`，包含 `writerlease.ErrStale` 原因；原映射和完整 baseline 正文保持不变。仅跳过 native admission 回调的隔离负控则提交成功并改变映射，精确触发目标断言。

源码与因果边界：

- `cmd/server/hashicorp_network_netns_linux_test.go:318` 在已有真实网络隔离、选主、旧进程重开追赶阶段后，调用独立 native phase；原 activation phase 行为与证据文件名保留。
- `cmd/server/hashicorp_native_admission_linux_test.go:32` 使用不同文件名、payload 和证据子目录。`:59` 以 fresh List 捕获的 `ExpectedFence` 调用一次 `writerlease.MethodFence`，不重试；确认 Fence 加一、epoch 前进、旧 token 消失，仍早于旧 Expires。
- `:47`、`:73`、`:97` 使用原 RPC/session/handle/token 的 `direct.lookup`，核对已 publish 的完整 canonical Ref 在 fence 前后及被拒提交后仍存在。`:75` 后的 `direct.commit` 使用原请求，未替换 handle，也未重建服务。
- `:79` 在检查提交错误之前保存提交后映射，因此负控中的成功提交和映射变化不能被后续新 writer 覆盖。`:85` 要求 errno 为 `ESTALE` 且 Message 包含 `writerlease.ErrStale.Error()`；`:89` 比较 Version、Size、Index、完整 Ref 和 Authority namespace apply watermark；`:94` 完整读回 baseline，最后显式 abort 原 RAM plan。
- `cmd/server/hashicorp_paused_writer_linux_test.go:108` 复用真实 RF3 prepare、三副本 signed PUT receipts、publish 路径。publish 请求按值传递，保存的原 commit request 显式回填返回 plan 的 Lease/Epoch/Fence 和 canonical Reference。
- 产品边界是 `fs/cluster/files/direct.go:694` 捕获 durable Record 的 admission callback，经 `fs/core/external.go:146` 放入 context，再在 `fs/replica/engine.go:71` 的 Authority prepare 内于 `:75` 调用，先于 `:80` 的 `PrepareReplication`。`fs/cluster/authority/hashicorp_authority.go:590` 将 prepare 串行在同一 Authority gate 内；`fs/cluster/writerlease/manager.go:419` 的 FenceExpected 走该 gate，`:520` Validate 检查已应用 lease 的 owner、generation、fence 和期限。`files/direct.go:705` 的 leaseError 将该原因与 `ESTALE` 组合，`files/protocol.go:153` 编入 wire errno/Message。这里验证的是 live plan 进入这一 native 提交边界后的拒绝，不依赖 missing-handle 结果。

固定身份：

- 产品 commit：`5f82ad6ae7ca18ef4a9c35f4518aa8ed24d08d54`；tree：`f1a05cd425827f76da66b1949343ca31877a63a5`。
- clean archive SHA256：`5b3336fe1ebb929baa1af5f94699087831ed49e4d1a3621038f64ed91b06d6ff`。独立只读审计逐项核对 2300 个非目录成员及 extra 路径，base 无差异；harness 仅修改两份既有测试并新增 native helper；negative 唯一产品差异是 `fs/replica/engine.go`。
- 三 Go 测试文件 patch SHA256：`ac0e396269f7eeea0e586ddc983ebb818baed91f5379afab748e2a6ba931448d`；negative patch SHA256：`e8c445c2b03abadc3cec07454082f4efcf6e574d01b5309e2010f71db947a34f`。负控只跳过 `Engine.Update` 中外部 CommitAdmission callback，保留 Authority、PrepareReplication、RF3、CAS、expiry 和持久化路径。

| 验证 | 结果 / package 时间 | native Fence | wire commit | Authority namespace apply watermark | 映射 |
|---|---|---|---|---|---|
| 隔离 harness 的 cmd/server 普通全包 | PASS / 32.911s | — | — | — | — |
| 纯 Go 产品与普通 harness，真实 netns | PASS / 20.443s | 3→4 | errno 116 + ErrStale 原因 | 39→39 | Version/Size/Index/Ref 不变，完整 baseline 读回 |
| 实际 race 产品与 race harness，真实 netns | PASS / 25.887s | 3→4 | errno 116 + ErrStale 原因 | 39→39 | 同上 |
| 仅 skip-admission 的产品，真实 netns | 精确目标断言预期 FAIL / 11.713s | 3→4 | errno 0，提交成功 | 39→45 | version 改变，Ref 变为原 writer 已 publish 的 Ref |

两次正控分别在旧 Expires 前 29.968324306s、29.830786358s 完成 native phase。负控使用同一个以旧 Expires 为 deadline 的 context，保存成功 commit 与变化后的映射后才在 `original live plan must fail native lease admission` 断言失败；此前已确认原 plan 仍在、同一 NodeID/incarnation/epoch/term/activation、fence 后旧 durable record 为空。负控在预期 Fatal 处终止，因而不要求产生后续 rejected-commit lookup 或显式 abort 证据。原 activation failover phase 在三轮均通过。

环境和清理边界：三个 HashiCorp Meta 是真实 OS 产品进程，各有 netns/veth；三个 RF3 Data 是独立 OS 产品进程；Gateway HTTP handler 运行在测试 harness 中。普通产品和常规测试均 `CGO_ENABLED=0 GOWORK=off`；race 产品与 harness 均 `CGO_ENABLED=1` 且启用 `-race`，未报告 race。所有数据和产物在 disk4 隔离目录；未触碰 `/data1` 或另一 worktree。三轮串行执行，owned process 集合前后为空，netns、bridge links、10.252.0.0/24 route 快照前后完全一致，保留既有用户 bridge。

`source_unchanged` 仅表示三测试文件和运行产品 binary 的前后 SHA 相同；完整产品源另以固定 archive 的逐项只读审计绑定，不能将它描述为完整源树前后独立快照。owned census 限于可见且 executable 位于本次隔离根的产品；network 快照覆盖上述 netns、bridge 和子网 route，不是全宿主全部资源普查。namespace 数值来自 `Status.DomainApplied["namespace"]`，是 Authority apply watermark，不是独立直读 native bbolt marker。运行时间仅作功能证据，不作性能结论。

门禁及未闭合：本轮完成隔离受影响包普通测试、真实 netns 普通/race 正控及精确负控。主树基于b519400整合相同三Go测试，SHA与隔离harness一致；最终cmd/server普通/race、全仓test/vet和纯Gotrimpath build全部exit0。未修改生产接口或卷格式。本证据不代替跨物理机、掉电、离线 engine 迁移/回滚，也不表示整个 Multi-Writer 验收矩阵已完成。

冻结证据 manifest：`evidence-manifest.sha256`（199 项，包含 archive 身份审计、摘要、三轮 raw JSON/log、三产品及 build 身份、test/negative patches）SHA256：`2f0b10c44eff8964bf8f7da6b509eeb094ffb55c0951c7fcf4bc3974b5dfbdbb`。整合门禁manifest位于`main-gates/verification-manifest.json`，SHA256为`fc215bb33152cedf877f65ce3f66d142c07b2fadb248c887d0dce38f03db6572`；公开JSON的SHA256为`a1579bf6286c30a8578581e32e23411f56f4880dd5a98fa2bfd70e5df01de86c`。公开机器可读摘要见 [JSON](hashicorp-native-admission-netns-20261126.json)；私有原始身份、凭据及运行状态不随本文发布。公开草稿不纳入该 evidence manifest，避免摘要引用 manifest 的循环。

原始证据根为`/srv/compactfs-xfs/disk4/cpfs-native-admission-run-20261126.ctspo7ad`。公开副本经复核单独发布；隔离根的原始draft和manifest继续保持不变。
