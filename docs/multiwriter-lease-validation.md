# 持久 Writer Lease 与元数据提交 Fence 验证

本次改动把远端 direct 写计划的所有权从进程内 plan 期限提升为 Meta 共识日志中的持久 writer lease。Lease 与 namespace、placement 进入同一个加权 Raft Authority，但使用独立 domain `writer-lease`。Acquire、Renew、Release、Revoke、FenceAll 和 Validate 都是有版本的事件；不同窗口可并行，Exclusive 范围与同 inode 任意窗口冲突。

## 线性化边界

`direct.commit` 仍通过 `core.File.CommitExternal*Admitted` 提交。`replica.Engine.Update` 在 `Authority.Transact` 的 prepare 内、`ReadBarrier` 之后执行 `meta.CommitAdmission`；admission 只在 RAM 中读取已应用的 lease 状态，不递归取得 Authority gate。随后同一 prepare 生成 namespace 事务。因此撤销/换代先成功时旧 writer 无法发布映射；旧 writer 的事务先进入提交时，撤销必须等待该事务完成。follower 的 `Apply` 只重放确定性 namespace 事务，不读取本地墙钟或重新验证 lease。

新 Meta term 激活时，在开放 namespace/file 服务之前持久执行 `FenceAll`，推进 generation 并清空所有旧 token。严格文件服务必须配置 lease manager；`ServerConfig.RequireDurableLeases` 缺少 manager 时拒绝启动，带 admission 的写入缺 durable token 时 fail closed。

## 时钟与提交边界

`writerlease.Manager` 创建时同时取得墙钟和 Go 单调 elapsed 锚点。此后 Acquire、Renew、List、RevokeSelection 和 Validate 共用一个线程安全 ratchet 时钟，每次读取取 `max(previousEffective, sourceWall, anchorWall+monotonicElapsed)`：真实 wall 向后校正不改写已观察时间，向前校正立即抬升，单调 elapsed 保证正常运行推进；主机 suspend 只推进 `CLOCK_REALTIME` 而不推进 Go monotonic 时，wall 抬升也会纳入 ratchet。绝对 `Expires` 仍按现有事件写入 Authority WAL/snapshot，磁盘或 Raft 格式没有变化；Apply 和恢复仍只把 leader 选择的值当数据，不读取 follower 时钟。

修复前这些路径直接读取 `time.Now().UTC()`。向后跳可让已过期 lease 重新有效并延长提交权，还可能使 Renew 生成早于旧期限的新期限后失败；向前跳会提前过期。只锚定初始墙钟加 monotonic 的中间版本又会让向前校时后的新期限仍落在旧 wall 时间线上，可能被 direct plan、STS 和客户端按真实 wall 立即判为过期。ratchet 设计让新 Acquire 的 `Expires` 立即使用校正后的 wall 加 TTL；如果前跳或 suspend 已越过旧期限，现有 active lease 会保守过期，writer 必须重新获取。向后校正不会复活旧 lease。所有 lease 变更与 metadata admission 仍由同一个 Authority gate 串行化，新的 Acquire 会确定性地删除已过期 ID，旧 token 不能与新 lease 并存，因此这些时间变化只影响有界 TTL 和可用性，不破坏 fencing generation 或双 writer 互斥。

该进程内保证从 Manager 创建持续到进程结束。重启后没有持久 ratchet 或单调锚点，已有绝对 `Expires` 会以新进程当时的墙钟重新开始比较；跨机器仍依赖既有部署时钟约束。未新增磁盘格式、墙钟偏移持久化或时钟同步服务。

## 产品侧精确撤销

严格 Meta 在认证控制 RPC 上提供三个管理方法，只有 `admin` 角色可调用：

- `writerlease.revoke`：按完整的 `{id, epoch, fence}` 精确撤销，或按 `namespace_id/file_id/writer_id/session_id/handle_id/range` 选择器撤销；exact 请求缺任一非零字段即拒绝，`range` 使用与 lease 相同的半开区间重叠语义。
- `writerlease.fence`：必须提交刚观察到的 `expected_fence`，在 prepare 内核对后推进 generation；generation 已变化返回 `conflict`，不会把管理员的旧观察当成无条件覆盖。
- `writerlease.list`：一次 Authority 读屏障内返回当前活动 lease、writerlease event epoch 和 fence；结果有界并排序。`list` 只用于诊断，不作为随后撤销的选择依据。

选择器在场内读取 applied lease map，并在同一个 `Authority.Transact` prepare 中生成撤销事件。若 Renew 先取得 Authority gate，撤销看到并移除续租后的 epoch；若撤销先提交，Renew 返回 stale。不会先 `Snapshot` 再由客户端逐条 Revoke，因此不存在选择到撤销之间的 TOCTOU。撤销与严格 `direct.commit` 共用同一个 gate：撤销先提交则 admission 失败，提交先进入 prepare 则撤销等待提交结束。

撤销返回实际移除数量、撤销事件的 writerlease epoch 和撤销时的 fence；选择器无匹配时返回数量 0，不写 WAL。事件 handler 把认证后的 admin principal 绑定进 reason。单条或批量撤销使用 writerlease event version 2 和完整 `targets` 记录；新 reader 继续接受 version 1 的 acquire/renew/release/fence 事件。旧 binary 遇到 version 2 revoke 会 fail closed，因此若曾执行管理撤销，回滚必须恢复升级前的 Authority journal/备份，不能静默改用旧 binary 读取新日志。

## 恢复

`writer-lease` 故意不建立第二个 native DB，状态完全由 Authority WAL 重建。正常启动由 Raft Apply 重放。离线完整/单 namespace 恢复在 `AppendRestoreRecords` 验证历史 watermark 前，调用 `Authority.ReplayDomain` 只重放该 domain 的 committed 事件；不会用伪造的零 watermark 跳过检查。全量恢复和单 namespace 恢复回归均覆盖该路径。

## 2026-11-22 实际执行

环境见[实际验证环境](multiwriter-environment.md)。以下命令全部成功：

```sh
CGO_ENABLED=0 GOWORK=off go test ./... -count=1
CGO_ENABLED=0 GOWORK=off go vet ./...
CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/compactfs .
CGO_ENABLED=0 GOWORK=off go test ./cmd/server ./fs/cluster/writerlease \
  ./fs/cluster/backup ./fs/meta ./fs/replica ./fs/core ./fs/cluster/files -count=1
CGO_ENABLED=0 GOWORK=off go test ./fs/cluster/writerlease ./fs/replica ./fs/cluster/files -count=1
CGO_ENABLED=1 GOWORK=off go test -race ./fs/cluster/writerlease ./fs/replica ./fs/cluster/files -count=1
```

`fs/replica/TestWriterLeaseAdmissionRejectsFencedRevokedAndExpiredCommits` 使用真实单节点 Authority、`replica.Engine`、bbolt namespace 和 core external commit：

1. writer-old 在固定范围取得持久 lease，并写出一版已确认数据；
2. `FenceAll` 持久递增 generation；
3. 旧 writer 带原 token 的 external commit 在 admission 返回 `writerlease.ErrStale`；
4. 目标窗口旧 `Ref`、文件长度和读取内容保持不变；
5. writer-new 取得同一范围后成功发布替换内容；
6. 对 writer-new 的 live token 执行精确 `RevokeSelection`，随后提交被 admission 拒绝，映射和读取内容保持第 5 步结果；
7. writer-expired 取得 `MinTTL` lease，等待单调期限实际到期后 Validate 返回 stale；即使 external plan deadline 仍在未来，提交仍由 writerlease admission 拒绝，映射和读取内容保持第 5 步结果。

`Manager` 回归覆盖范围冲突、Renew 替换 epoch、旧 token stale、同 ID 重试幂等、伪造 Fence 拒绝、Release 后范围复用、FenceAll 清空旧 token，以及关闭并重开 Authority 后从 WAL 恢复 lease/fence。新增回归覆盖精确/范围选择撤销、错误 epoch/fence、空匹配幂等、条件 Fence、并发 Renew 与选择撤销的 gate 顺序、v1/v2 事件重放，以及真实 HMAC WebSocket 上非 admin 拒绝和 admin list/revoke。admin exact revoke 还要求完整非零 `{id, epoch, fence}`；缺 fence 在 RPC 参数层返回 invalid argument，非零但错误的 fence 经认证 RPC 返回 conflict 且 lease 保持不变，正确 fence 才撤销。收紧后重新运行真实三进程 runner，报告 `/data1/cpfs-exact-fence-Ujjj8i/report.json` 为 `success=true`、10 项检查，精确撤销返回 `revoked=1, epoch=9, fence=1`，恢复旧 writer 的 commit 得到 stale，产品 SHA256 `ab4982ed1458f6b595587ff9a516ac5886a3974ee6a5e32a02b4e4907a7c0988`。

时钟回归使用真实单节点 Authority/bbolt 与确定性时间源：向前 wall 跳 24 小时后旧 lease 返回 stale，新 Acquire 的期限精确等于跳后 wall 加 TTL，Renew 推进 epoch 后旧 token 仍 stale；向后 wall 不回退活动期限，也不复活 monotonic 已到期 token；模拟 suspend 只推进 wall、不推进 monotonic 时旧 lease 保守过期，新期限位于恢复后的 wall 时间线。并发读取回归在 race 模式下覆盖 ratchet 的互斥和单调性。它不是实际 OS/NTP 改钟或真实 suspend/resume 验收。

## 计划续租

支持持久 lease 的 Meta 在 volume 握手声明 `writer_renew`。`direct.begin`/`direct.append` 返回 `lease_epoch`、`lease_fence`、新的提交期限和 `renew_after`（到期半程）。客户端在跨窗口上传和最终提交前按需调用不可重放的 `direct.renew`；Meta 同时校验原 handle/session/文件、精确 epoch/fence，先在同一 Authority 中 durable Renew 并更新本地 token，再重签该窗口原不可变前像的读取 STS。下一个 `direct.prepare` 用新期限签 upload/attempt 票据；最终 metadata admission 使用更新后的 token。旧 epoch、伪造 fence、过期或失配计划返回 `ESTALE`，但已上传的不可变对象仍不会改变 inode 映射。

该能力为可选握手位，旧客户端不调用；新客户端在旧服务上保持原 PlanTTL 行为。重连基线拒绝 `writer_renew` 降级，避免同一句柄在续租过程中悄悄失去持久 lease 语义。单元/协议回归覆盖旧 epoch 和伪造 fence、续租后的读取 STS 到期时间前移、客户端安装新计划，以及关闭句柄按新 epoch 释放。`lease_epoch` 是整个 `writer-lease` domain 的全局事件序号；其他 Writer 在两次客户端调用之间的 Acquire/Release/Renew/Revoke 会让续租结果跳号。客户端因此只接受同一 lease ID、fence 精确不变、epoch 严格前进且新期限均在未来的响应，并已用另一 Writer 的 Acquire/Release 构造跳号回归。

## 已准备对象写票重签

`writer_renew_objects` 是独立于 `writer_renew` 的可选能力。客户端在 `direct.prepare` 后、三副本 PUT 前发现计划已到 `renew_after` 时，调用 `direct.renew_object`；请求携带原 lease、精确 epoch/fence 和 ObjectID。服务端只查找该计划下的精确对象，要求尚未 publish、不是 Existing、Ref 等于 placement Record、descriptor 属于当前 namespace、UploadID/AttemptID 非空且 reservation 未过期，并通过或拒绝后才持久 Renew。错误 ObjectID、已发布对象和已过期 reservation 不会推进 epoch；撤销、换代和旧 epoch 返回 `ESTALE`。

Renew 成功即安装新 token。若随后写票或读票签发失败，服务端保留新 epoch、清空与新期限不匹配的旧读票，并返回整体失败，不发送部分 Object。每张新写票的到期时间取 durable lease 与 `Prepared.Expires` 的较早值；客户端还检查 ObjectID、canonical Ref、三副本、Transfer/UploadID/AttemptID、节点和票据期限均未改变。Append 的第二窗口只有 Index/Ref 与完整计划不同，客户端因此只合并 lease 公共字段，不套用完整计划相等检查。

协议测试覆盖成功重签、新 HMAC STS 实际完成 RF3 PUT 与 publish、reservation 期限封顶、错误 ObjectID/已发布对象/过期 reservation/撤销在 Renew 前拒绝、签发失败后新 epoch 保留且旧读票清空、旧 epoch 返回 `ESTALE`、Append 第二窗口，以及缺少能力时不发送未知 mutation。重连同时禁止 `writer_renew_objects` 从 true 降为 false。

真实三进程回归已用独立 writer 在 unique 1 MiB `direct.prepare` 后调用 `direct.renew_object`：Meta 持久 epoch 6→7、fence 保持 1；ObjectID/Ref、三节点/incarnation、UploadID/AttemptID 均不变，三张 STS 指纹全部更新。writer 只用续签票据完成三个 durable Data PUT 和 publish，runner 在 commit 前用普通 SDK 确认 inode 仍读旧正文，放行 commit 后读回新正文。原始报告和命令见[Prepared 上传重签验证](multiwriter-renew-object-validation.md)。本次执行 Data proxy 路由；direct 路由没有在该报告中执行。

该能力不能撤销已经准入的 HTTP PUT，也不改变最终线性化点：旧 writer 仍可能留下不可变孤儿对象，但 `direct.commit` 的 durable admission 会拒绝发布 inode 映射。上传期间 heartbeat 与孤儿 GC 仍是后续工作。

## Data PUT 鉴权过期的有界自动重签

Data 的授权拒绝对外保持通用 403；当注入的 `Authorize` 返回带 code 的 `cluster.RPCError` 时，Server 和 Forwarder 都在读取 body/转发前附加 `X-Cpfs-Authorization-Code`。Client 将其保留为 `HTTPStatusError`，只有 403 + `unauthenticated` 才算“票据可能过期”。本地签发阶段若返回控制层 `unauthenticated/missing or expired credentials`，还要求原票据 AK/secret/token 完整且已过期才允许重试。

`writeLeaf` 对每个 RF3 副本最多重试一次。同一对象的三个 worker 共享一个 `directObjectUpload`：首个鉴权过期触发一次不可重放 `direct.renew_object`，其余 worker 使用同一结果；ObjectID、canonical Ref、UploadID、AttemptID、descriptor 和节点/incarnation 转移范围必须保持不变，客户端只安装更新的 STS 与严格前进的 lease epoch。网络错误、503、无码 403、`permission_denied`、重签失败或 `ESTALE` 一律不复用请求体；重签成功后的第二次 403 也直接失败。最终提交仍由 durable admission 校验最新 epoch/fence，因此该重试不扩大旧 writer 的提交权。

真实 net/http direct 与 proxy 协议回归覆盖：三副本各注入一次过期后全部重试成功、6 次 PUT 的 upload/attempt/descriptor/节点范围逐项一致、客户端安装最新 epoch 并通过 commit admission；普通权限拒绝、503 与第二次鉴权失败不重放；显式推进 epoch 后旧计划上传返回 `ESTALE` 且不再发 PUT。该验证仍是单进程内多 HTTP 服务，不是三进程过期注入或跨 leader 慢 PUT；后者仍列在[暂停 writer 与 Fence 验证](multiwriter-delayed-writer-validation.md)的未完成边界。

## 尚未完成

- 三进程暂停 writer、admin 精确撤销后迟到 commit 和跨选主 `FenceAll` 已完成真实回归；旧 writer 不能在撤销/换代后发布窗口，新 writer 映射在后续 Meta 强杀、authority 丢失和 RF3 修复后保持，详见[暂停 writer 与 Fence 验证](multiwriter-delayed-writer-validation.md)。管理侧 Revoke/Fence 已封装为 `cpfs server writerlease list|revoke|fence` 并复用认证 RPC；CLI 单测覆盖真实 HMAC 控制面、参数约束和 non-admin 拒绝，见[分布式运行](distributed-operations.md)。
- writerlease event version 2 已覆盖新 reader 对 v1/v2 的 WAL 重放与 mismatch fail-closed；尚未在升级/回滚演练中启动旧 binary 读取新日志。回滚边界保持“恢复旧 Authority journal/备份”，不提供降级重写。
- 数据对象本身不可变，被 fence 或撤销的 writer 已上传的孤儿对象仍按现有安全回收边界处理；不能据此宣称跨 leader 物理 GC 已完成。
