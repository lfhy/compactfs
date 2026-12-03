# HashiCorp 首启业务授权尝试历史（2026-12-04）

本步给显式首启 serving policy 增加 protocol2：启动前保存原始 origin，每次受支持的授权发布先持久化与精确 grant SHA 绑定的 intent。grant 被删除后，新建本地 Gate/Read 对象仍能观察 `AuthorizationAttempted=true`，不能把“目前没有 grant 文件”解释成“从未尝试授权”。**首轮真实 QA FAIL 原件保留；修复后的局部机制与五门禁已通过，整体迁移仍未完成。**

父提交为 `f428b2b20bee56e31b6c0a9394501cbfdf7702b9`。首轮失败源码和完整输入分别保存在 `source-v1/MANIFEST.json`、`main-qa-v1/INPUTS.json`。修复后的 source-v2 冻结 16 个 Go 文件（10 production、6 tests），完整输入 1,682 份，父输入 1,677 份中 1,666 份不变。最终五门禁、实际产品 ELF/日志及资源审计已填入[机器记录](hashicorp-serving-authorization-history-20261204.json)。本步不改依赖、卷格式或 Raft snapshot 格式。

## 显式策略与版本

`BuildHashiCorpFirstStartActivationHoldWithServingHistory` 与旧 `WithServing` builder 参数相同，仍生成 activation hold v2，明确写 `serving_protocol_version=2`。旧 `WithServing` 保持 protocol1；origin、intent 和公开 Read 结果本身均为 schema v1，不能把 Read 的 `Version=1` 误读成旧 serving protocol。

coordinator 新选项为 `HashiCorpFirstStartServingHistory`。命令行 `--hashicorp-first-start-serving-history` 必须同时显式启用 `--hashicorp-first-start-serving-hold`，TOML 对应 `[cluster.migration_rollout]` 下 `hashicorp_first_start_serving_history=true` 与 `hashicorp_first_start_serving_hold=true`。其余原始 source fence、receipt、bundle、seed、完整 roots、quarantine 和服务作用域配置仍必需；本选项不是独立迁移命令。

首次创建该策略时写 coordinator state v7；原 v1–v6 不自动升级，也不能通过修改开关把已有 state 的策略静默切换。v7 仍不能接受 legacy proof 进入 serving；它只把 protocol2 固定在 Start 之前。原 source inventory、tamper、first-start release/Complete 及 rollback 检查继续存在。

## Origin 与授权 intent

`hashicorp-first-start-serving-history-origin.json` 保存 node/service、activation hold/serving leaf SHA、原 seed inventory SHA，以及真实 initializing bootstrap canonical bytes 的 SHA。identity 和 bootstrap 必须与实际 target membership、配置和代数一致。以后 bootstrap 合法变为 complete，Read 仍返回原 initializing SHA，不刷新期望。

`PublishHashiCorpFirstStartServingHold` 先发布原 leaf，再建立并同步 origin；所有成员在 Node.Start 前必须通过完整 binding 检查。leaf-only 崩溃窗口只允许仍处于 initializing、且没有 activation attempt/Complete/grant/intent 的原链重试补 origin。已经完成 bootstrap 的根不能补造 origin，缺失、漂移或跨 node/service 的记录失败关闭。

原单成员 trusted-operator publisher 及 plan Resume 对 protocol2 均先同步 origin，再 no-replace 发布 `hashicorp-first-start-serving-history-intent.json`；intent 绑定 node/service、origin SHA 和将发布的精确 canonical authorization SHA。必须完成 intent 文件及父目录 Sync，才可发布 grant；重试也重新建立这些持久化边界。已有 grant 缺 intent，或 intent 指向另一 grant 时直接拒绝，不根据现有 grant 倒填历史。plan 在任何新 intent/grant 前预检全员已知 intent/grant 冲突。

`PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition` 只保存原有固定全员 release plan，**不写任何成员 authorization intent 或 grant**。Resume 继续使用原 proof/time/Complete/root map 和 exact grant bytes，不能以新的 leader、当前业务 tail 或时间重建授权。部分授权后已经放行的成员可能有业务，`release_pending` 不表示从未服务。

`ReadHashiCorpFirstStartServingHistory(ctx, directory, nodeID, service)` 是有界本地读取：公开结果包含 `OriginSHA256`、原 hold/leaf/seed/bootstrap 摘要，以及 `AuthorizationAttempted`、`AuthorizationSHA256` 和 `Granted`。有效 intent 没有 grant 时为 attempted=true/granted=false，Gate 保持 held；这同时覆盖“发布前失败”和“旧 grant 删除”，结果不推断二者原因。每份历史记录上限 16KiB，严格 canonical/schema、regular-file/ancestor path 和身份校验；nil/canceled context 或任一错误返回全零 Read 结果，内核 I/O 不能被 ctx 强制中断。

错误不承诺磁盘零副作用：intent 在目录 Sync 失败时可能已经可见，Read 保守观察 attempted=true；这不等于失败调用已经保证掉电后仍保留该记录。受支持 publisher 重试必须先重新 Sync 原字节，再继续 grant。不得因为调用返回错误而删除、重写或降级已有 origin/intent。

## 兼容与信任边界

旧 protocol1 hold 和授权 canonical bytes、默认 builder、原授权许可语义保持；required protocol1 新增两次 Lstat，拒绝混入 protocol2 history 文件。普通无 required serving policy 的 Gate 仍缓存 legacy 判定，不把历史文件扫描加入默认请求路径。protocol2 下 product/member capture 在原有预算及窗口内结合 native/durable 验证检查历史链；旧 capture/effects/member 的 quorum、owner、pure-observer 和完整重建边界继续保留。

这份历史只覆盖**受支持 publisher** 的持久授权尝试。它不是签名、全员证明验证、Raft/quorum/lease、新的 serving 授权或对有权删除整组文件者的防篡改承诺。原 trusted operator 仍必须自行验证外部 whole-target proof；opaque proof 的 SHA 不会因此变成语义证明。Complete 不替代当前 product owner，intent 不绕过原 fresh quorum/generation/Lease/Fencing Gate。

本步不证明从未服务、未执行业务、全部 Issue 历史或完整 Raft 控制历史。whole-member semantic consumer、原 `HashiCorp target readback changed after confirm`、coordinator 的 proof 验证→持久 release_pending→serving 串联、started-target fenced rollback、性能以及跨物理机/物理掉电资格均为 OPEN。

## 首轮真实失败与显式 wire v2 修复

`main-qa-v1` 的受影响包普通测试实际 exit1，wall **102.841353 秒**，完整输入 1,681 份，前后源码不变。Auth 的 `TestAuthFirstStartServingWeightedToHashiCorpProcesses` 报 `actual held Auth initialization capture: metadata authority histories diverged`；Meta 的同类原进程测试报 `real initialized held Meta capture failed: validate product initialization capture response: metadata authority histories diverged`。根因是新 history 读取已进入计费窗口，结果仍用旧 capture 的严格 `+18` 记录契约，产生了不兼容输出。原 guard 的真实拒绝不能删成 PASS；首轮未执行 race、全仓 test、vet 或 build。

失败后的独立资源 cut 观察到 **0 个 owned 进程残留、15 个声明的唯一端口均可重新绑定**。它只说明该失败轮的自有资源已回收，不是修复后的全功能资格。首轮源码、实际 ELF、日志、RESULT 与 FAILED-RESOURCE-CUT 全部保留；本文 v1 原件也不覆盖。

修复采用显式 product/member capture result v2：`Binding.ServingHistory` 非 nil 当且仅当结果 Version=2；原无 history 的结果仍 Version=1，字段因 omitempty 不进入旧 canonical bytes，旧 product `Records == Durable.Records+18` 保持严格。新 product history 结果的 exact overhead 依次为 origin-only **+24**、存在 intent 无 grant **+26**、intent+grant **+28**。member 只增加原有 exclusive minimum 边界到 **22/24/26**，并保留原共享预算；不声称 member 汇总记录数能由摘要独立精确重算。

request、Owner、native、durable 和 typed history 仍各自 Version=1。effects 的 outer wrapper 仍 v1，但可以嵌套经过严格解码的 product result v2，内外 digest 均独立验证。版本变化不能用放松旧计数或任意 v1 扩字段替代。新增独立 codec 测试只从一次真实 protocol1 capture 构造明确的 synthetic history-v2/member DTO 变异，验证重算 SHA 后的错误身份、service、hold/leaf/seed、版本、grant/attempt 和 off-by-one 计数仍拒绝全零；真实 protocol2 产品资格由修复后的原产品普通/race回归提供，作用域仍限同宿主机制。

## 修复后执行与来源

| 检查 | exit | 秒 |
| --- | --- | --- |
| 受影响6包普通测试 | 0 | 102.640663 |
| 受影响6包 race | 0 | 197.102154 |
| go test ./... | 0 | 113.051922 |
| go vet ./... | 0 | 1.665488 |
| pure-Go trimpath build | 0 | 4.068842 |

四个真实产品变体共26次子进程启动、按变体去重30次端口重新绑定、14份成员采集和12份精确 grant 读回通过；4份 history runtime 覆盖6阶段/3成员，共72份类型化观察，最终12组 origin/intent 保持原始字节，intent 绑定的 grant SHA 与原计划一致，未发现owned进程残留。原fixture仍断言每次join/端口释放，独立审计只复核声明的唯一端口。日志、ELF、完整输入与原始记录保存在 `/srv/compactfs-xfs/disk2/cpfs-serving-history-root-20261204-91dow81b`，详见机器记录。

普通测试及 build 使用 `CGO_ENABLED=0 GOWORK=off`，race 使用 `CGO_ENABLED=1 GOWORK=off`；测试数据及 TMPDIR 仅使用 disk2/disk4 自有隔离目录。独立 unit 测试用真实 fresh static import/seed inventory，完成 marker 和外部 proof 仍是明确的机制 fixture，不能冒充实际产品初始化。实际 Meta/Auth 两个原进程回归使用 protocol2，普通/race均核对 before/prepared/partial/final/reelected/cold 六阶段原始历史字节。Meta 原自有 Data heartbeat 暂停窗口保持，不能授予 busy availability 或全程迁移资格。

静态 unit v1 已完整保留；v2 修正 native state 子目录以及故障注入过早命中 origin Sync 的夹具问题。两次均未运行 Go，不能写成真实产品 FAIL 或旧生产缺陷。随后任何首次编译/执行失败都须独立留存，不覆盖源码、ELF、日志或断言。

| 入口 | 源码 |
| --- | --- |
| protocol2 builder 与 hold schema | [activation](../fs/cluster/authority/hashicorp_first_start_activation.go) |
| origin/intent 与本地 Read | [serving history](../fs/cluster/authority/hashicorp_first_start_serving_history.go) |
| direct publisher/Gate 与原 full binding | [serving](../fs/cluster/authority/hashicorp_first_start_serving.go) |
| 原计划 Prepare/Resume 与全员预检 | [release plan](../fs/cluster/authority/hashicorp_first_start_serving_release.go) |
| capture 的有界 history 校验 | [product capture](../fs/cluster/authority/product_initialization_capture.go) |
| coordinator state v7 / CLI | [rollout](../cmd/cluster/migration_rollout.go)、[command](../cmd/server/migration_rollout.go) |
| 独立单测 | [unit tests](../fs/cluster/authority/hashicorp_first_start_serving_history_independent_test.go)、[codec](../fs/cluster/authority/history_capture_codec_independent_linux_test.go) |
| 实际产品回归 | [Meta](../cmd/server/first_start_serving_process_linux_test.go)、[Auth](../cmd/auth/first_start_serving_process_linux_test.go) |

部署/恢复须整体保留 origin、intent、原 hold/leaf/seed/receipt、plan/.complete 与原授权，不得通过删文件恢复“从未授权”的推断。旧二进制或旧响应解析器不支持新协议/response/state版本时应明确拒绝；不要对旧root/state就地开新开关。新策略仍没有自动生产切换的完整consumer。

性能审查补充：40ms是原fixture显式心跳周期，产品默认5s；三Data的75次/s仅为忽略RPC耗时的上界，不是本步测得吞吐。本步无性能矩阵、无性能提升结论。
